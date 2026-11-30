"""Test CLI pipeline.run_worker cho cả 2 chế độ: --mode jsonl và --mode kafka."""

import json
import re
from pathlib import Path

import pytest

from pipeline import run_worker as cli
from pipeline.kafka_transport import (
    TOPIC_DLQ,
    TOPIC_REQUESTS_BULK,
    TOPIC_REQUESTS_LIVE,
    TOPIC_RESULTS,
    InMemoryBroker,
    InMemoryConsumer,
    InMemoryProducer,
)
from src.llm_client import Completion, LLMTransientError
from tests.conftest import model_json


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


class _ScriptedBackend:
    def __init__(self, fail_on_text: str | None = None):
        self.calls = 0
        self.fail_on_text = fail_on_text

    def complete(self, messages, response_format, max_tokens):
        del response_format, max_tokens
        self.calls += 1
        review_text = re.search(r"<review>\n(.*)\n</review>", messages[1]["content"], re.S).group(1)
        if self.fail_on_text and self.fail_on_text in review_text:
            raise LLMTransientError("vLLM timeout")
        if "Sạc nhanh" in review_text:
            content = model_json(("charging_speed", "positive", "Sạc nhanh"))
        else:
            content = model_json()
        return Completion(content, "stop", "qwen3.5-2b", 120, 20, 0.2, 1)


def test_run_worker_cli_jsonl_mode_and_resume(tmp_path, monkeypatch, request_payload, capsys):
    input_path = tmp_path / "requests.jsonl"
    out_dir = tmp_path / "out"

    valid = {**request_payload, "review_key": "rv_ok"}
    with_rating = {**request_payload, "review_key": "rv_rating", "rating": 5}
    bad_earphones = {**request_payload, "review_key": "rv_ear", "category_id": "earphones"}
    bad_wall = {**request_payload, "review_key": "rv_wall", "category_id": "wall_car_charger"}
    wrong_ps = {**request_payload, "review_key": "rv_ps", "prediction_set_id": "other_set"}

    records = [valid, with_rating, bad_earphones, bad_wall, wrong_ps]
    input_path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records), encoding="utf-8")

    backend = _ScriptedBackend()
    monkeypatch.setattr(cli, "_make_llm_backend", lambda *a, **kw: (backend, None, None))

    rc = cli.main(
        [
            "--mode",
            "jsonl",
            "--backend",
            "vllm",
            "--input-jsonl",
            str(input_path),
            "--out-dir",
            str(out_dir),
        ]
    )
    assert rc == 0
    summary1 = json.loads(capsys.readouterr().out)
    assert summary1["mode"] == "jsonl"
    assert summary1["worker"]["published_results"] == 1
    assert summary1["worker"]["published_dlq"] == 4
    assert summary1["worker"]["committed"] == 5
    # Chỉ gọi model đúng 1 lần cho request hợp lệ; 4 request lỗi contract bị chặn trước
    assert backend.calls == 1

    results = _read_jsonl(out_dir / "results.jsonl")
    assert len(results) == 1
    assert results[0]["review_key"] == "rv_ok"
    assert results[0]["status"] == "ok"
    assert results[0]["predictions"][0]["evidence_grounded"] is True
    assert "text" not in results[0]

    dlq = _read_jsonl(out_dir / "dlq.jsonl")
    assert [(d["review_key"], d["error_code"]) for d in dlq] == [
        ("rv_rating", "invalid_request"),
        ("rv_ear", "invalid_request"),
        ("rv_wall", "invalid_request"),
        ("rv_ps", "prediction_set_mismatch"),
    ]

    # Chạy lại trên cùng out_dir -> resume sau commits.log, 0 message mới
    rc2 = cli.main(
        [
            "--mode",
            "jsonl",
            "--backend",
            "vllm",
            "--input-jsonl",
            str(input_path),
            "--out-dir",
            str(out_dir),
        ]
    )
    assert rc2 == 0
    summary2 = json.loads(capsys.readouterr().out)
    assert summary2["worker"]["consumed"] == 0
    assert len(_read_jsonl(out_dir / "results.jsonl")) == 1


def test_run_worker_cli_kafka_mode_roundtrip_and_transient_exit_code(monkeypatch, request_payload, capsys):
    broker = InMemoryBroker()
    seed_producer = InMemoryProducer(broker)
    seed_producer.send(
        TOPIC_REQUESTS_BULK,
        "rv_bulk",
        json.dumps({**request_payload, "review_key": "rv_bulk"}).encode("utf-8"),
    )
    seed_producer.send(
        TOPIC_REQUESTS_LIVE,
        "rv_live",
        json.dumps({**request_payload, "review_key": "rv_live"}).encode("utf-8"),
    )
    seed_producer.send(
        TOPIC_REQUESTS_BULK,
        "rv_bad",
        json.dumps({**request_payload, "review_key": "rv_bad", "category_id": "earphones"}).encode("utf-8"),
    )

    monkeypatch.setattr(
        cli,
        "KafkaConsumerClient",
        lambda bootstrap, topics, group_id, **kw: InMemoryConsumer(broker, topics, group_id),
    )
    monkeypatch.setattr(cli, "KafkaProducerClient", lambda bootstrap, **kw: InMemoryProducer(broker))

    # Lần 1: thành công -> exit 0
    monkeypatch.setattr(cli, "_make_llm_backend", lambda *a, **kw: (_ScriptedBackend(), None, None))
    rc = cli.main(["--mode", "kafka", "--backend", "vllm", "--max-empty-polls", "1"])
    assert rc == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["worker"]["consumed"] == 3
    assert summary["worker"]["published_results"] == 2
    assert summary["worker"]["published_dlq"] == 1
    assert summary["worker"]["committed"] == 3

    results = [json.loads(m.value) for m in broker.messages(TOPIC_RESULTS)]
    assert [r["review_key"] for r in results] == ["rv_live", "rv_bulk"]
    dlq = [json.loads(m.value) for m in broker.messages(TOPIC_DLQ)]
    assert [d["review_key"] for d in dlq] == ["rv_bad"]

    # Lần 2: gặp LLMTransientError -> dừng không commit, exit 1
    seed_producer.send(
        TOPIC_REQUESTS_LIVE,
        "rv_retry",
        json.dumps({**request_payload, "review_key": "rv_retry", "text": "TRIGGER_TRANSIENT"}).encode("utf-8"),
    )
    monkeypatch.setattr(
        cli,
        "_make_llm_backend",
        lambda *a, **kw: (_ScriptedBackend(fail_on_text="TRIGGER_TRANSIENT"), None, None),
    )
    rc_fail = cli.main(["--mode", "kafka", "--backend", "vllm", "--max-empty-polls", "1"])
    assert rc_fail == 1
    summary_fail = json.loads(capsys.readouterr().out)
    assert summary_fail["worker"]["committed"] == 0
    assert summary_fail["worker"]["stopped_on_transient"] is not None
    # Offset của rv_retry chưa bị commit
    assert broker.committed[("absa-worker", TOPIC_REQUESTS_LIVE, 0)] == 1


# ---------------------------------------------------------------- --llm-target local | server


def test_llm_target_default_is_local_and_key_optional():
    env = cli.llm_target_env(None, environ={})
    assert env["ABSA_LLM_TARGET"] == "local" and env["ABSA_LLM_BASE_URL"] == "http://127.0.0.1:8000"
    assert "ABSA_LLM_API_KEY" not in env


def test_llm_target_server_needs_key_and_uses_tunnel_url():
    with pytest.raises(ValueError, match="cần API key"):
        cli.llm_target_env("server", environ={})
    env = cli.llm_target_env("server", environ={"ABSA_LLM_API_KEY": "k"})
    assert env["ABSA_LLM_BASE_URL"].startswith("https://") and env["ABSA_LLM_API_KEY"] == "k"
    # an explicit base URL (e.g. a new ngrok domain) wins over the file
    env = cli.llm_target_env("server", environ={"ABSA_LLM_API_KEY": "k", "ABSA_LLM_BASE_URL": "https://new.example"})
    assert env["ABSA_LLM_BASE_URL"] == "https://new.example"
    with pytest.raises(ValueError, match="không có"):
        cli.llm_target_env("cloud", environ={})


def test_launch_is_refused_for_the_server_target():
    env = cli.llm_target_env("server", environ={"ABSA_LLM_API_KEY": "k"})
    with pytest.raises(ValueError, match="--launch"):
        cli._make_llm_backend("vllm", launch=True, startup_timeout=1, log_dir=None, environ=env)


class _Resp:
    def __init__(self, status, models=()):
        self.status_code = status
        self._models = models

    def json(self):
        return {"data": [{"id": m} for m in self._models]}


@pytest.mark.parametrize(
    ("resp", "message"),
    [(_Resp(401), "401"), (_Resp(503), "503"), (_Resp(200, ["other-model"]), "không serve")],
)
def test_preflight_stops_before_consuming(monkeypatch, resp, message):
    seen = {}

    def fake_get(url, headers, timeout):
        seen.update(url=url, headers=headers)
        return resp

    monkeypatch.setattr(cli.httpx, "get", fake_get)
    with pytest.raises(RuntimeError, match=message):
        cli.preflight("https://x.example/", "qwen3.5-2b", "secret")
    assert seen["url"] == "https://x.example/v1/models" and seen["headers"]["Authorization"] == "Bearer secret"


def test_preflight_passes_when_key_and_model_match(monkeypatch):
    monkeypatch.setattr(cli.httpx, "get", lambda url, headers, timeout: _Resp(200, ["qwen3.5-2b"]))
    cli.preflight("http://127.0.0.1:8000", "qwen3.5-2b", None)
