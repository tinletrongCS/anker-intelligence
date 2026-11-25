"""Phần thuần của harness benchmark (không cần GPU/vLLM)."""

from datetime import UTC, datetime

import pytest

from eval.bench_serving import (
    DEFAULT_FIXTURES,
    GpuSampler,
    RecordingBackend,
    classify_server_failure,
    json_schema_valid,
    load_fixtures,
    make_run_dir,
    percentile,
    summarize,
)
from eval.build_smoke_fixtures import build_requests
from src.llm_client import Completion


def test_percentile_linear_interpolation():
    assert percentile([], 50) is None
    assert percentile([3.0], 95) == 3.0
    assert percentile([1, 2, 3, 4], 50) == 2.5
    assert percentile(list(range(1, 101)), 95) == pytest.approx(95.05)


@pytest.mark.parametrize(
    ("log", "expected"),
    [
        ("torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 20.00 MiB", "OOM"),
        ("ValueError: No available memory for the cache blocks", "OOM"),
        ("RuntimeError: CUDA driver version is insufficient for CUDA runtime version", "CUDA_COMPAT"),
        ("CUDA error: no kernel image is available for execution on the device", "CUDA_COMPAT"),
        ("ModuleNotFoundError: No module named 'vllm'", "STARTUP_FAILED"),
    ],
)
def test_failure_classification_does_not_call_everything_oom(log, expected):
    assert classify_server_failure(log) == expected


def test_run_dir_never_overwrites(tmp_path):
    now = datetime(2026, 11, 22, 13, 0, tzinfo=UTC)
    path = make_run_dir("S1", root=tmp_path, now=now)
    assert path.name == "20261122T130000Z_S1"
    with pytest.raises(FileExistsError):
        make_run_dir("S1", root=tmp_path, now=now)
    with pytest.raises(ValueError):
        make_run_dir("../x", root=tmp_path)


def test_smoke_fixtures_are_valid_requests_without_labels_or_rating():
    reviews, digest = load_fixtures(DEFAULT_FIXTURES)
    assert 30 <= len(reviews) <= 50
    assert len({(r.review_key, r.content_hash) for r in reviews}) == len(reviews)
    assert {r.category_id.value for r in reviews} == {"charger", "cable", "power_bank", "earphones"}
    raw = DEFAULT_FIXTURES.read_text(encoding="utf-8")
    assert "rating" not in raw and "aspect" not in raw  # không mang nhãn seed vào benchmark
    assert len(digest) == 64
    assert load_fixtures(DEFAULT_FIXTURES, limit=5)[1] != digest


def test_smoke_fixtures_reproducible_from_seed():
    expected = [r.model_dump_json(exclude_none=True) for r in build_requests()]
    assert DEFAULT_FIXTURES.read_text(encoding="utf-8").splitlines() == expected


def test_json_schema_valid():
    assert json_schema_valid('{"predictions": []}')
    assert not json_schema_valid('{"predictions": [')
    assert not json_schema_valid('{"predictions": [], "confidence": 1}')
    assert not json_schema_valid(None)


def test_recording_backend_keeps_completions():
    completion = Completion('{"predictions": []}', "stop", "m", 10, 5, 0.2, 1)

    class Inner:
        def complete(self, messages, response_format, max_tokens):
            return completion

    backend = RecordingBackend(Inner())
    backend.complete([], {}, 384)
    assert backend.take() == [completion] and backend.take() == []


def test_gpu_sampler_records_peak(tmp_path):
    values = iter(["600", "4100", "3900"])
    sampler = GpuSampler(tmp_path / "gpu.csv", runner=lambda cmd: next(values))
    for _ in range(3):
        sampler.sample_once()
    sampler.stop()
    assert sampler.peak_mib == 4100
    assert (tmp_path / "gpu.csv").read_text().splitlines()[0] == "unix_time,memory_used_mib"


def _record(latency, status="ok", grounded=(True,), tokens=20, completions=1, outcome="result"):
    base = {
        "outcome": outcome,
        "latency_s": latency,
        "json_valid_first": status != "invalid_output",
        "completions": [{"latency_s": latency / completions, "completion_tokens": tokens, "prompt_tokens": 500}]
        * completions,
    }
    if outcome != "result":
        return {**base, "error": "timeout: ReadTimeout", "status": None, "predictions": []}
    error = "malformed_json: x" if status == "invalid_output" else None
    preds = [{"aspect_id": "a", "sentiment": "positive", "evidence_grounded": g} for g in grounded]
    return {**base, "status": status, "error_message": error, "predictions": preds if status == "ok" else []}


def test_summarize_serving_metrics():
    records = [
        _record(2.0),  # cold
        _record(1.0, grounded=(True, False)),
        _record(1.0, status="invalid_output"),
        _record(1.5, completions=2),
        _record(60.0, outcome="transient_error"),
    ]
    summary = summarize(records, wall_s=60.0)
    assert (summary["completed"], summary["failed"], summary["timeouts"]) == (4, 1, 1)
    assert summary["latency_s"]["cold_first"] == 2.0
    assert summary["latency_s"]["warm_p50"] == 1.0
    assert summary["throughput"]["reviews_per_min"] == pytest.approx(4.0)
    assert summary["json_validity_first_attempt"] == 0.75
    assert summary["status_ok_rate"] == 0.75
    assert summary["length_retries"] == 1
    assert summary["evidence_grounding_rate"] == pytest.approx(3 / 4)
    assert summary["error_codes"] == {"malformed_json": 1}
