"""CLI chạy AI Worker (Role 3): Kafka hoặc JSONL ``absa_request_v1`` -> ``AbsaCore`` -> kết quả / DLQ.

Ví dụ chạy với Kafka thật + vLLM tự khởi động trên máy này (target local, mặc định):
    python -m pipeline.run_worker --mode kafka --backend vllm --llm-target local --launch --daemon

Ví dụ chạy với Kafka thật, inference trên GPU của owner qua ngrok (``python -m scripts.share_llm``):
    ABSA_LLM_API_KEY=<key> python -m pipeline.run_worker --mode kafka --backend vllm --llm-target server --daemon

Target lấy từ ``conf/llm_targets.yaml`` (chỉ đổi endpoint; model/prompt/taxonomy vẫn từ runtime.toml).
``ABSA_LLM_BASE_URL`` nếu được đặt sẽ ghi đè base_url của target. Trước khi đọc message, worker gọi
``/v1/models`` với key: sai key hoặc sai model thì dừng ngay, không ghi hàng loạt ``model_error``.

Ví dụ chạy offline trên file JSONL ``absa_request_v1`` do DI xuất sẵn:
    python -m pipeline.run_worker --mode jsonl --backend fake-empty \
        --input-jsonl eval/fixtures/smoke_reviews.jsonl --out-dir /tmp/ai_worker_out
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
import yaml

from src.core import AbsaCore
from src.llm_client import ChatClient, Completion
from src.settings import AI_ROOT, load_settings
from src.worker import run_worker

from .kafka_transport import (
    TOPIC_DLQ,
    TOPIC_REQUESTS_BULK,
    TOPIC_REQUESTS_LIVE,
    TOPIC_RESULTS,
    JsonlRequestTransport,
    KafkaConsumerClient,
    KafkaProducerClient,
    KafkaWorkerTransport,
)

SERVE_SCRIPT = AI_ROOT / "scripts" / "serve_vllm.sh"
LLM_TARGETS = AI_ROOT / "conf" / "llm_targets.yaml"


def llm_target_env(
    target: str | None, environ: dict[str, str] | None = None, path: Path = LLM_TARGETS
) -> dict[str, str]:
    """Environment for load_settings with the endpoint of the chosen target. Never reads a key from a file."""
    env = dict(os.environ if environ is None else environ)
    conf = yaml.safe_load(path.read_text(encoding="utf-8"))
    name = target or conf["default"]
    if name not in conf["targets"]:
        raise ValueError(f"--llm-target {name!r} không có trong {path.name}: {sorted(conf['targets'])}")
    t = conf["targets"][name]
    env.setdefault("ABSA_LLM_BASE_URL", t["base_url"])
    key_env = t.get("api_key_env")
    if key_env and env.get(key_env):
        env["ABSA_LLM_API_KEY"] = env[key_env]
    elif t.get("api_key_required"):
        raise ValueError(f"target {name!r} cần API key trong biến môi trường {key_env}")
    env["ABSA_LLM_TARGET"] = name
    env.setdefault("ABSA_WORKER_CONCURRENCY", str(t.get("concurrency", 1)))
    for key, value in (t.get("serve_env") or {}).items():
        env.setdefault(key, str(value))
    return env


def preflight(base_url: str, model: str, api_key: str | None, timeout_s: float = 20.0) -> None:
    """Fail before consuming anything if the endpoint rejects the key or does not serve the configured model."""
    headers = {"ngrok-skip-browser-warning": "1"} | ({"Authorization": f"Bearer {api_key}"} if api_key else {})
    try:
        resp = httpx.get(f"{base_url.rstrip('/')}/v1/models", headers=headers, timeout=timeout_s)
    except httpx.HTTPError as exc:
        raise RuntimeError(f"không gọi được {base_url}/v1/models: {exc}") from exc
    if resp.status_code == 401:
        raise RuntimeError(f"{base_url} từ chối API key (401): kiểm tra ABSA_LLM_API_KEY")
    if resp.status_code != 200:
        raise RuntimeError(f"{base_url}/v1/models trả HTTP {resp.status_code}")
    served = [m.get("id") for m in resp.json().get("data", [])]
    if model not in served:
        raise RuntimeError(f"{base_url} không serve model {model!r} (đang có {served})")


class FakeEmptyBackend:
    """Backend giả lập trả về rỗng để kiểm thử transport không cần GPU."""

    def complete(self, messages: list[dict[str, str]], response_format: dict[str, Any], max_tokens: int) -> Completion:
        del messages, response_format, max_tokens
        return Completion('{"predictions": []}', "stop", "FAKE", 0, 0, 0.0, 1)


class _VllmServer:
    """Khởi chạy và tắt ``scripts/serve_vllm.sh`` gọn gàng mà không phụ thuộc ``eval/``."""

    def __init__(self, log_path: Path, env: dict[str, str] | None = None):
        self.log_path = log_path
        self.env = env if env is not None else dict(os.environ)
        self.proc: subprocess.Popen[str] | None = None
        self._log_fh = None

    def start(self) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_fh = self.log_path.open("w", encoding="utf-8")
        self.proc = subprocess.Popen(
            ["bash", str(SERVE_SCRIPT)],
            cwd=AI_ROOT,
            env=self.env,
            stdout=self._log_fh,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )

    def wait_ready(self, health_fn: Callable[[], bool], timeout_s: float) -> tuple[bool, float]:
        started = time.perf_counter()
        while time.perf_counter() - started < timeout_s:
            if self.proc is not None and self.proc.poll() is not None:
                return False, time.perf_counter() - started
            if health_fn():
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
        if self._log_fh is not None:
            self._log_fh.close()
        return self.proc.returncode


def _make_llm_backend(
    backend_kind: str,
    *,
    launch: bool,
    startup_timeout: float,
    log_dir: Path | None,
    environ: dict[str, str] | None = None,
) -> tuple[Any, ChatClient | None, _VllmServer | None]:
    if backend_kind == "fake-empty":
        return FakeEmptyBackend(), None, None

    env = dict(os.environ if environ is None else environ)
    settings = load_settings(environ=env)
    client = ChatClient(settings.llm)
    server: _VllmServer | None = None
    if launch and urlparse(settings.llm.base_url).hostname not in ("127.0.0.1", "localhost"):
        client.close()
        raise ValueError("--launch chỉ dùng với target chạy vLLM trên máy này (local, colab); "
                         "server do owner chạy scripts.share_llm")
    if launch:
        log_path = (log_dir / "vllm_server.log") if log_dir else Path(tempfile.gettempdir()) / "absa_vllm_server.log"
        server = _VllmServer(log_path, env)
        server.start()
        ready, elapsed = server.wait_ready(client.health, startup_timeout)
        if not ready:
            server.stop()
            client.close()
            raise RuntimeError(f"vLLM serve không sẵn sàng sau {elapsed:.1f}s (xem log tại {log_path})")
    elif not client.health():
        client.close()
        raise RuntimeError(f"Không kết nối được tới vLLM tại {settings.llm.base_url}/health")
    try:
        preflight(settings.llm.base_url, settings.llm.model, settings.llm.api_key)
    except RuntimeError:
        client.close()
        if server is not None:
            server.stop()
        raise
    return client, client, server


def _progress(args: argparse.Namespace, total: int | None, desc: str):
    """tqdm (stderr) cập nhật sau mỗi kết quả: số review đã xong, tốc độ, ETA, phân bố status."""
    if args.no_progress:
        return None, None
    from collections import Counter

    from tqdm import tqdm

    bar = tqdm(total=total, desc=desc, unit="review", dynamic_ncols=True, smoothing=0.05)
    counts: Counter = Counter()

    def on_outcome(_message, outcome) -> None:
        counts[outcome.status] += 1
        bar.update(1)
        bar.set_postfix(dict(counts), refresh=False)

    return bar, on_outcome


def build_parser() -> argparse.ArgumentParser:
    default_kafka = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["kafka", "jsonl"], default="kafka")
    parser.add_argument("--backend", choices=["vllm", "fake-empty"], default="vllm")
    parser.add_argument("--launch", action="store_true", help="Tự khởi động scripts/serve_vllm.sh và tắt khi xong")
    parser.add_argument(
        "--llm-target", default=None, help="local | server (conf/llm_targets.yaml); mặc định theo file (local)"
    )
    parser.add_argument("--startup-timeout", type=float, default=900.0)

    parser.add_argument("--kafka-bootstrap", default=default_kafka)
    parser.add_argument("--group-id", default="absa-worker")
    parser.add_argument("--request-topics", default=f"{TOPIC_REQUESTS_LIVE},{TOPIC_REQUESTS_BULK}")
    parser.add_argument("--result-topic", default=TOPIC_RESULTS)
    parser.add_argument("--dlq-topic", default=TOPIC_DLQ)

    parser.add_argument("--input-jsonl", default=None, help="File JSONL absa_request_v1 (bắt buộc khi --mode jsonl)")
    parser.add_argument("--out-dir", default=None, help="Thư mục output JSONL (bắt buộc khi --mode jsonl)")

    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument(
        "--concurrency", type=int, default=None,
        help="Số request chạy đồng thời tới model (= max_num_seqs của vLLM). Mặc định: concurrency của --llm-target",
    )
    parser.add_argument("--no-progress", action="store_true", help="Tắt thanh tiến độ tqdm")
    parser.add_argument("--daemon", action="store_true", help="Poll liên tục tới khi Ctrl+C hoặc gặp LLMTransientError")
    parser.add_argument("--poll-timeout-ms", type=int, default=1000)
    parser.add_argument("--max-empty-polls", type=int, default=3)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    env = llm_target_env(args.llm_target) if args.backend == "vllm" else dict(os.environ)
    settings = load_settings(environ=env)
    ps_id = settings.prediction_set.prediction_set_id
    if args.concurrency is None:
        args.concurrency = int(env.get("ABSA_WORKER_CONCURRENCY", "1"))
    out_dir = Path(args.out_dir) if args.out_dir else None

    if args.mode == "jsonl":
        if not args.input_jsonl or out_dir is None:
            raise ValueError("--mode jsonl bắt buộc phải truyền cả --input-jsonl và --out-dir")

    backend = client = server = consumer = producer = bar = None
    try:
        backend, client, server = _make_llm_backend(
            args.backend,
            launch=args.launch,
            startup_timeout=args.startup_timeout,
            log_dir=out_dir,
            environ=env,
        )
        core = AbsaCore(settings.taxonomy, backend, settings.core)

        if args.mode == "jsonl":
            assert out_dir is not None
            transport = JsonlRequestTransport(Path(args.input_jsonl), out_dir)
            total = transport.remaining if args.max_messages is None else min(transport.remaining, args.max_messages)
            bar, on_outcome = _progress(args, total, f"ABSA jsonl x{args.concurrency}")
            stats = run_worker(core, transport, max_messages=args.max_messages, concurrency=args.concurrency,
                               on_outcome=on_outcome)  # fmt: skip
        else:
            topics = tuple(t.strip() for t in args.request_topics.split(",") if t.strip())
            if not topics:
                raise ValueError("--request-topics không được rỗng")
            consumer = KafkaConsumerClient(
                args.kafka_bootstrap, topics=topics, group_id=args.group_id, max_poll_records=max(1, args.concurrency)
            )
            producer = KafkaProducerClient(args.kafka_bootstrap)
            transport = KafkaWorkerTransport(
                consumer,
                producer,
                result_topic=args.result_topic,
                dlq_topic=args.dlq_topic,
                poll_timeout_ms=args.poll_timeout_ms,
                max_empty_polls=None if args.daemon else args.max_empty_polls,
            )
            bar, on_outcome = _progress(args, args.max_messages, f"ABSA kafka x{args.concurrency}")
            stats = run_worker(core, transport, max_messages=args.max_messages, concurrency=args.concurrency,
                               on_outcome=on_outcome)  # fmt: skip

        summary = {
            "mode": args.mode,
            "backend": args.backend,
            "concurrency": args.concurrency,
            "llm_target": env.get("ABSA_LLM_TARGET"),
            "llm_base_url": settings.llm.base_url if args.backend == "vllm" else None,
            "prediction_set_id": ps_id,
            "worker": stats.as_dict(),
        }
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        return 0 if stats.stopped_on_transient is None else 1
    finally:
        if bar is not None:
            bar.close()
        if producer is not None:
            producer.close()
        if consumer is not None:
            consumer.close()
        if client is not None:
            client.close()
        if server is not None:
            server.stop()


if __name__ == "__main__":
    sys.exit(main())
