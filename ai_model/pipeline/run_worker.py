"""CLI chạy AI Worker (Role 3): Kafka hoặc JSONL ``absa_request_v1`` -> ``AbsaCore`` -> kết quả / DLQ.

Ví dụ chạy với Kafka thật + vLLM tự khởi động:
    python -m pipeline.run_worker --mode kafka --backend vllm --launch --daemon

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
) -> tuple[Any, ChatClient | None, _VllmServer | None]:
    if backend_kind == "fake-empty":
        return FakeEmptyBackend(), None, None

    settings = load_settings(environ=os.environ)
    client = ChatClient(settings.llm)
    server: _VllmServer | None = None
    if launch:
        log_path = (log_dir / "vllm_server.log") if log_dir else Path(tempfile.gettempdir()) / "absa_vllm_server.log"
        server = _VllmServer(log_path)
        server.start()
        ready, elapsed = server.wait_ready(client.health, startup_timeout)
        if not ready:
            server.stop()
            client.close()
            raise RuntimeError(f"vLLM serve không sẵn sàng sau {elapsed:.1f}s (xem log tại {log_path})")
    elif not client.health():
        client.close()
        raise RuntimeError(f"Không kết nối được tới vLLM tại {settings.llm.base_url}/health")
    return client, client, server


def build_parser() -> argparse.ArgumentParser:
    default_kafka = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["kafka", "jsonl"], default="kafka")
    parser.add_argument("--backend", choices=["vllm", "fake-empty"], default="vllm")
    parser.add_argument("--launch", action="store_true", help="Tự khởi động scripts/serve_vllm.sh và tắt khi xong")
    parser.add_argument("--startup-timeout", type=float, default=900.0)

    parser.add_argument("--kafka-bootstrap", default=default_kafka)
    parser.add_argument("--group-id", default="absa-worker")
    parser.add_argument("--request-topics", default=f"{TOPIC_REQUESTS_LIVE},{TOPIC_REQUESTS_BULK}")
    parser.add_argument("--result-topic", default=TOPIC_RESULTS)
    parser.add_argument("--dlq-topic", default=TOPIC_DLQ)

    parser.add_argument("--input-jsonl", default=None, help="File JSONL absa_request_v1 (bắt buộc khi --mode jsonl)")
    parser.add_argument("--out-dir", default=None, help="Thư mục output JSONL (bắt buộc khi --mode jsonl)")

    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--daemon", action="store_true", help="Poll liên tục tới khi Ctrl+C hoặc gặp LLMTransientError")
    parser.add_argument("--poll-timeout-ms", type=int, default=1000)
    parser.add_argument("--max-empty-polls", type=int, default=3)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = load_settings(environ=os.environ)
    ps_id = settings.prediction_set.prediction_set_id
    out_dir = Path(args.out_dir) if args.out_dir else None

    if args.mode == "jsonl":
        if not args.input_jsonl or out_dir is None:
            raise ValueError("--mode jsonl bắt buộc phải truyền cả --input-jsonl và --out-dir")

    backend = client = server = consumer = producer = None
    try:
        backend, client, server = _make_llm_backend(
            args.backend,
            launch=args.launch,
            startup_timeout=args.startup_timeout,
            log_dir=out_dir,
        )
        core = AbsaCore(settings.taxonomy, backend, settings.core)

        if args.mode == "jsonl":
            assert out_dir is not None
            transport = JsonlRequestTransport(Path(args.input_jsonl), out_dir)
            stats = run_worker(core, transport, max_messages=args.max_messages)
        else:
            topics = tuple(t.strip() for t in args.request_topics.split(",") if t.strip())
            if not topics:
                raise ValueError("--request-topics không được rỗng")
            consumer = KafkaConsumerClient(args.kafka_bootstrap, topics=topics, group_id=args.group_id)
            producer = KafkaProducerClient(args.kafka_bootstrap)
            transport = KafkaWorkerTransport(
                consumer,
                producer,
                result_topic=args.result_topic,
                dlq_topic=args.dlq_topic,
                poll_timeout_ms=args.poll_timeout_ms,
                max_empty_polls=None if args.daemon else args.max_empty_polls,
            )
            stats = run_worker(core, transport, max_messages=args.max_messages)

        summary = {
            "mode": args.mode,
            "backend": args.backend,
            "prediction_set_id": ps_id,
            "worker": stats.as_dict(),
        }
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        return 0 if stats.stopped_on_transient is None else 1
    finally:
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
