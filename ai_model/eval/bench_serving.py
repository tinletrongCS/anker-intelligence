"""Benchmark serving (G1) cho Qwen/Qwen3.5-2B qua vLLM, tái sử dụng AI Core qua HTTP.

Mỗi lần chạy tạo một thư mục MỚI eval/runs/<UTC>_<RUN_ID>/ (không ghi đè):
  meta.json      model + revision, versions, cấu hình serve/llm/core, dataset hash, git HEAD
  requests.jsonl từng review: latency, tokens, finish_reason, status, JSON validity, grounding
  gpu.csv        mẫu VRAM (nvidia-smi) trong suốt lần chạy
  server.log     log của vllm serve (khi --launch)
  summary.json   p50/p95, reviews/phút, tokens/s, peak VRAM, lỗi, trạng thái run

Ví dụ (đổi đúng một biến mỗi lần):
  python -m eval.bench_serving --run-id S1 --launch --limit 5
  python -m eval.bench_serving --run-id S2 --launch --limit 5 --serve-env ENFORCE_EAGER=false

Chỉ đo serving. JSON validity / grounding KHÔNG phải chất lượng ABSA (G2 cần gold set riêng).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from pydantic import ValidationError

from src.contracts import ModelOutput, PredictionStatus, ReviewInput
from src.core import AbsaCore
from src.llm_client import ChatClient, Completion, LLMTransientError
from src.serving import check_weights, vllm_serve_args
from src.settings import AI_ROOT, ENV_SERVE_PREFIX, Settings, load_settings

RUNS_DIR = AI_ROOT / "eval" / "runs"
DEFAULT_FIXTURES = AI_ROOT / "eval" / "fixtures" / "smoke_reviews.jsonl"
SERVE_SCRIPT = AI_ROOT / "scripts" / "serve_vllm.sh"
RUN_ID_PATTERN = re.compile(r"^[A-Z][A-Z0-9_-]{0,31}$")

OOM_PATTERNS = ("CUDA out of memory", "OutOfMemoryError", "torch.OutOfMemoryError", "No available memory for the cache")
COMPAT_PATTERNS = (
    "CUDA driver version is insufficient",
    "cudaErrorCallRequiresNewerDriver",
    "no kernel image is available",
    "PTX was compiled with an unsupported toolchain",
    "undefined symbol",
    "CUDA error: the provided PTX",
)


# ---------------------------------------------------------------------------
# Hàm thuần (có unit test)
# ---------------------------------------------------------------------------


def percentile(values: Sequence[float], q: float) -> float | None:
    """Percentile nội suy tuyến tính (giống numpy mặc định). None nếu không có dữ liệu."""
    if not values:
        return None
    data = sorted(values)
    pos = (len(data) - 1) * q / 100
    low = int(pos)
    high = min(low + 1, len(data) - 1)
    return data[low] + (data[high] - data[low]) * (pos - low)


def classify_server_failure(log_text: str) -> str:
    """Phân biệt OOM với lỗi tương thích CUDA/kernel; không gộp mọi lỗi thành OOM."""
    if any(p in log_text for p in COMPAT_PATTERNS):
        return "CUDA_COMPAT"
    if any(p in log_text for p in OOM_PATTERNS):
        return "OOM"
    return "STARTUP_FAILED"


def make_run_dir(run_id: str, root: Path = RUNS_DIR, now: datetime | None = None) -> Path:
    if not RUN_ID_PATTERN.match(run_id):
        raise ValueError(f"run_id không hợp lệ: {run_id!r} (vd. S1, S2, F2)")
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")
    path = root / f"{stamp}_{run_id}"
    path.mkdir(parents=True, exist_ok=False)  # không bao giờ ghi đè run cũ
    return path


def load_fixtures(path: Path, limit: int | None = None) -> tuple[list[ReviewInput], str]:
    """Đọc JSONL absa_request_v1; trả về request và sha256 của đúng các dòng được dùng."""
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if limit is not None:
        lines = lines[:limit]
    reviews = [ReviewInput.model_validate_json(line) for line in lines]
    digest = hashlib.sha256(("\n".join(lines) + "\n").encode()).hexdigest()
    return reviews, digest


def json_schema_valid(content: str | None) -> bool:
    if content is None:
        return False
    try:
        ModelOutput.model_validate_json(content)
        return True
    except ValidationError:
        return False


class RecordingBackend:
    """Bọc ChatBackend, ghi lại từng Completion để đo mà không sửa AI Core."""

    def __init__(self, inner):
        self.inner = inner
        self.calls: list[Completion] = []

    def complete(self, messages, response_format, max_tokens):
        completion = self.inner.complete(messages, response_format, max_tokens)
        self.calls.append(completion)
        return completion

    def take(self) -> list[Completion]:
        calls, self.calls = self.calls, []
        return calls


def summarize(records: list[dict], wall_s: float) -> dict:
    """Tổng hợp số liệu serving từ requests.jsonl."""
    done = [r for r in records if r["outcome"] == "result"]
    failed = [r for r in records if r["outcome"] != "result"]
    latencies = [r["latency_s"] for r in done]
    warm = [r["latency_s"] for r in done[1:]]  # bỏ request đầu (cold)
    completion_tokens = sum(c.get("completion_tokens") or 0 for r in done for c in r["completions"])
    completion_time = sum(c["latency_s"] for r in done for c in r["completions"])
    prompt_tokens = [c["prompt_tokens"] for r in done for c in r["completions"] if c.get("prompt_tokens")]
    predictions = [p for r in done for p in r["predictions"]]
    statuses = Counter(r["status"] for r in done)
    error_codes = Counter((r.get("error_message") or "").split(":", 1)[0] for r in done if r.get("error_message"))
    first_json_valid = [r["json_valid_first"] for r in done]
    return {
        "requests": len(records),
        "completed": len(done),
        "failed": len(failed),
        "failed_by_type": dict(Counter(r["outcome"] for r in failed)),
        "timeouts": sum(1 for r in failed if "timeout" in (r.get("error") or "").lower()),
        "status_counts": dict(statuses),
        "error_codes": dict(error_codes),
        "latency_s": {
            "p50": percentile(latencies, 50),
            "p95": percentile(latencies, 95),
            "max": max(latencies) if latencies else None,
            "cold_first": latencies[0] if latencies else None,
            "warm_p50": percentile(warm, 50),
            "warm_p95": percentile(warm, 95),
        },
        "throughput": {
            "reviews_per_min": len(done) / wall_s * 60 if wall_s > 0 and done else None,
            "output_tokens_per_s": completion_tokens / completion_time if completion_time > 0 else None,
            "mean_prompt_tokens": sum(prompt_tokens) / len(prompt_tokens) if prompt_tokens else None,
            "request_phase_wall_s": wall_s,
        },
        "json_validity_first_attempt": sum(first_json_valid) / len(first_json_valid) if first_json_valid else None,
        "status_ok_rate": statuses.get(PredictionStatus.ok.value, 0) / len(done) if done else None,
        "length_retries": sum(1 for r in done if len(r["completions"]) > 1),
        "predictions": len(predictions),
        "evidence_grounding_rate": (
            sum(1 for p in predictions if p["evidence_grounded"]) / len(predictions) if predictions else None
        ),
    }


# ---------------------------------------------------------------------------
# GPU, versions, server
# ---------------------------------------------------------------------------


def _run(cmd: list[str], timeout: float = 20) -> str:
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=True).stdout.strip()


def gpu_static(runner: Callable[[list[str]], str] = _run) -> dict:
    fields = "name,driver_version,compute_cap,memory.total,memory.used,memory.free"
    try:
        values = runner(["nvidia-smi", f"--query-gpu={fields}", "--format=csv,noheader,nounits", "-i", "0"])
    except (OSError, subprocess.SubprocessError) as exc:
        return {"error": str(exc)}
    keys = ["name", "driver_version", "compute_cap", "memory_total_mib", "memory_used_mib", "memory_free_mib"]
    return dict(zip(keys, [v.strip() for v in values.split(",")], strict=False))


@dataclass
class GpuSampler:
    """Lấy mẫu VRAM đã dùng (MiB) của toàn GPU theo chu kỳ, ghi vào gpu.csv."""

    out_path: Path
    interval_s: float = 0.5
    runner: Callable[[list[str]], str] = _run
    samples: list[tuple[float, int]] = field(default_factory=list)
    _stop: threading.Event = field(default_factory=threading.Event)
    _thread: threading.Thread | None = None

    def sample_once(self) -> None:
        try:
            used = int(
                self.runner(["nvidia-smi", "--query-gpu=memory.used", "--format=csv,noheader,nounits", "-i", "0"])
            )
        except (OSError, subprocess.SubprocessError, ValueError):
            return
        self.samples.append((time.time(), used))

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.sample_once()
            self._stop.wait(self.interval_s)

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
        with self.out_path.open("w", encoding="utf-8") as fh:
            fh.write("unix_time,memory_used_mib\n")
            fh.writelines(f"{t:.3f},{m}\n" for t, m in self.samples)

    @property
    def peak_mib(self) -> int | None:
        return max((m for _, m in self.samples), default=None)


def runtime_versions(python: str = sys.executable) -> dict:
    """Version của các gói runtime, lấy trong tiến trình con (tiến trình benchmark không import torch/vllm)."""
    script = (
        "import json, importlib.metadata as md\n"
        "out = {}\n"
        "for pkg in ['vllm', 'torch', 'transformers', 'triton', 'flashinfer-python', 'xgrammar']:\n"
        "    try: out[pkg] = md.version(pkg)\n"
        "    except md.PackageNotFoundError: out[pkg] = None\n"
        "try:\n"
        "    import torch; out['torch_cuda'] = torch.version.cuda; out['cuda_available'] = torch.cuda.is_available()\n"
        "except Exception as exc: out['torch_error'] = repr(exc)\n"
        "print(json.dumps(out))\n"
    )
    try:
        out = json.loads(_run([python, "-c", script], timeout=120))
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        out = {"error": str(exc)}
    out["python"] = platform.python_version()
    return out


def git_state() -> dict:
    try:
        head = _run(["git", "-C", str(AI_ROOT), "rev-parse", "HEAD"])
        dirty = bool(_run(["git", "-C", str(AI_ROOT), "status", "--porcelain", "--", "."]))
    except (OSError, subprocess.SubprocessError):
        return {"head": None, "dirty": None}
    return {"head": head, "dirty": dirty}


class ServerProcess:
    def __init__(self, log_path: Path, env: dict[str, str]):
        self.log_path = log_path
        self.env = env
        self.proc: subprocess.Popen | None = None
        self._log = None

    def start(self) -> None:
        self._log = self.log_path.open("w", encoding="utf-8")
        self.proc = subprocess.Popen(
            ["bash", str(SERVE_SCRIPT)],
            cwd=AI_ROOT,
            env=self.env,
            stdout=self._log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def wait_ready(self, health: Callable[[], bool], timeout_s: float) -> tuple[bool, float]:
        started = time.perf_counter()
        while time.perf_counter() - started < timeout_s:
            if self.proc is not None and self.proc.poll() is not None:
                return False, time.perf_counter() - started
            if health():
                return True, time.perf_counter() - started
            time.sleep(1.0)
        return False, time.perf_counter() - started

    def stop(self) -> int | None:
        if self.proc is None:
            return None
        if self.proc.poll() is None:
            os.killpg(self.proc.pid, signal.SIGINT)
            try:
                self.proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait(timeout=30)
        if self._log:
            self._log.close()
        return self.proc.returncode


# ---------------------------------------------------------------------------
# Chạy benchmark
# ---------------------------------------------------------------------------


def _request_record(review: ReviewInput, calls: list[Completion], latency_s: float, result=None, error=None) -> dict:
    record = {
        "review_key": review.review_key,
        "content_hash": review.content_hash,
        "category_id": review.category_id.value,
        "text_chars": len(review.text),
        "latency_s": latency_s,
        "completions": [
            {
                "finish_reason": c.finish_reason,
                "prompt_tokens": c.prompt_tokens,
                "completion_tokens": c.completion_tokens,
                "latency_s": c.latency_s,
                "http_attempts": c.attempts,
            }
            for c in calls
        ],
        "json_valid_first": json_schema_valid(calls[0].content) if calls else False,
        "raw_content_last": calls[-1].content[:2000] if calls else None,
    }
    if result is not None:
        record.update(
            outcome="result",
            status=result.status.value,
            error_message=result.error_message,
            predictions=[
                {"aspect_id": p.aspect_id, "sentiment": p.sentiment.value, "evidence_grounded": p.evidence_grounded}
                for p in result.predictions
            ],
        )
    else:
        record.update(outcome=error[0], error=error[1], status=None, predictions=[])
    return record


def run(args: argparse.Namespace) -> dict:
    serve_env = {f"{ENV_SERVE_PREFIX}{k.upper()}": v for k, v in (kv.split("=", 1) for kv in args.serve_env)}
    env = {**os.environ, **serve_env}
    settings: Settings = load_settings(environ=env)
    reviews, dataset_sha256 = load_fixtures(Path(args.fixtures), args.limit)
    # Kiểm tra mọi cấu hình TRƯỚC khi tạo thư mục run, để run lỗi cấu hình không để lại thư mục rỗng
    manifest = check_weights(settings)
    serve_args = vllm_serve_args(settings)
    run_dir = make_run_dir(args.run_id)

    meta = {
        "run_id": args.run_id,
        "note": args.note,
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "command": sys.argv,
        "model": {
            "model_id": settings.prediction_set.model_id,
            "revision": settings.prediction_set.revision,
            "manifest_verified": manifest.get("all_verified"),
        },
        "prediction_set": asdict(settings.prediction_set),
        "serve": {**asdict(settings.serve), "model_dir": str(settings.serve.model_dir)},
        "serve_env_overrides": serve_env,
        "vllm_serve_args": serve_args,
        "llm": {k: v for k, v in asdict(settings.llm).items() if k != "api_key"},
        "core": asdict(settings.core),
        "dataset": {"path": str(args.fixtures), "sha256": dataset_sha256, "reviews": len(reviews)},
        "versions": runtime_versions(),
        "gpu_before": gpu_static(),
        "git": git_state(),
    }
    (run_dir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    sampler = GpuSampler(run_dir / "gpu.csv", interval_s=args.gpu_interval)
    sampler.start()
    client = ChatClient(settings.llm)
    server = ServerProcess(run_dir / "server.log", env) if args.launch else None
    summary: dict = {"run_id": args.run_id, "run_dir": str(run_dir.relative_to(AI_ROOT))}
    records: list[dict] = []
    try:
        if server:
            server.start()
            ready, startup_s = server.wait_ready(client.health, args.startup_timeout)
            summary["startup_s"] = startup_s
            if not ready:
                server.stop()
                log_text = (run_dir / "server.log").read_text(encoding="utf-8", errors="replace")
                summary["status"] = classify_server_failure(log_text) if server.proc.poll() is not None else "TIMEOUT"
                return summary
        elif not client.health():
            summary["status"] = "SERVER_UNAVAILABLE"
            return summary

        backend = RecordingBackend(client)
        core = AbsaCore(settings.taxonomy, backend, settings.core)
        phase_start = time.perf_counter()
        with (run_dir / "requests.jsonl").open("w", encoding="utf-8") as out:
            for review in reviews:
                started = time.perf_counter()
                try:
                    result = core.analyze(review)
                    record = _request_record(review, backend.take(), time.perf_counter() - started, result=result)
                except LLMTransientError as exc:
                    record = _request_record(
                        review, backend.take(), time.perf_counter() - started, error=("transient_error", str(exc))
                    )
                except Exception as exc:  # ghi lại mọi lỗi để phân tích, không dừng cả run
                    record = _request_record(
                        review, backend.take(), time.perf_counter() - started, error=("exception", repr(exc))
                    )
                records.append(record)
                out.write(json.dumps(record, ensure_ascii=False) + "\n")
                out.flush()
        summary.update(summarize(records, time.perf_counter() - phase_start))
        summary["status"] = "COMPLETED"
        return summary
    finally:
        if server and server.proc and server.proc.poll() is None:
            summary["server_exit_code"] = server.stop()
        sampler.stop()
        client.close()
        baseline = meta["gpu_before"].get("memory_used_mib")
        summary["vram_mib"] = {
            "baseline_before_run": int(baseline) if baseline and str(baseline).isdigit() else baseline,
            "peak_total": sampler.peak_mib,
            "samples": len(sampler.samples),
        }
        summary["finished_at"] = datetime.now(UTC).isoformat(timespec="seconds")
        (run_dir / "summary.json").write_text(
            json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", required=True, help="S1, S2, S3, S4, F2, F3 ...")
    parser.add_argument("--fixtures", default=str(DEFAULT_FIXTURES))
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--launch", action="store_true", help="tự chạy scripts/serve_vllm.sh và đo startup")
    parser.add_argument("--serve-env", action="append", default=[], metavar="KEY=VALUE", help="ghi đè serve.<key>")
    parser.add_argument("--startup-timeout", type=float, default=900.0)
    parser.add_argument("--gpu-interval", type=float, default=0.5)
    parser.add_argument("--note", default="")
    summary = run(parser.parse_args(argv))
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0 if summary.get("status") == "COMPLETED" else 1


if __name__ == "__main__":
    sys.exit(main())
