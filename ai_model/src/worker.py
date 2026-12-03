"""AI worker: một message absa_request_v1 -> một message kết quả (absa_result_v1) hoặc một bản ghi DLQ.

Không phụ thuộc transport: Kafka, file JSONL hay fake transport trong test đều cài ``Transport``.
Adapter Kafka CHƯA có (G3 bị chặn: chưa có broker và thư viện client trong env, xem report AI-IMPL-03).

Ngữ nghĩa giao nhận (at-least-once):
- Request hợp lệ -> ``AbsaCore.analyze`` -> publish kết quả (ok / invalid_output / model_error) -> commit offset.
- Request sai contract (JSON hỏng, sai schema, category ngoài taxonomy, key lệch review_key, prediction_set lệch)
  -> publish bản ghi DLQ -> commit. Không bao giờ sinh kết quả, nên không thể bị hiểu là "không có aspect".
- ``LLMTransientError`` (server sập/timeout sau khi client đã retry có giới hạn): KHÔNG publish, KHÔNG commit,
  dừng vòng lặp. Message được giao lại ở lần chạy sau.
- Publish lỗi (exception từ transport): không commit, exception đi ra ngoài.
- ``predictions=[]`` chỉ xuất hiện trong kết quả ``status=ok``: model trả JSON hợp lệ và không có aspect nào.

Batch (``concurrency`` > 1): lấy tối đa N message ĐÃ SẴN (không chờ đủ N), gọi model đồng thời để vLLM batch
chúng, rồi publish + commit THEO ĐÚNG THỨ TỰ poll. Gặp ``LLMTransientError`` ở message thứ k: các message trước
k đã publish + commit, message k và mọi message sau nó không publish, không commit (giao lại lần sau).
"""

# src/worker.py
import json
import time
from collections import Counter, deque
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

from pydantic import ValidationError

from .contracts import ERROR_MESSAGE_MAX_CHARS, ReviewInput
from .core import AbsaCore, PredictionSetMismatchError
from .llm_client import LLMTransientError

DLQ_SCHEMA_VERSION = "absa_dlq_v1"  # DELTA: README có topic pipeline.dlq.v1 nhưng chưa chốt schema
DLQ_STAGE = "ai_worker"


@dataclass(frozen=True)
class Message:
    key: str | None  # Kafka key = review_key (001_init.sql: review.review_key)
    value: bytes
    ref: Any = None  # vị trí (partition/offset, số dòng...) do transport quản lý


@dataclass(frozen=True)
class Outcome:
    kind: Literal["result", "dlq"]
    key: str | None
    value: bytes  # JSON UTF-8
    status: str  # ok | invalid_output | model_error | <error_code của DLQ>
    latency_s: float


class Transport(Protocol):
    def poll(self) -> Message | None: ...

    def publish(self, outcome: Outcome) -> None:
        """Chỉ trả về khi bản ghi đã được ghi chắc chắn (Kafka: producer ack). Lỗi thì ném exception."""

    def commit(self, message: Message) -> None: ...

    # Tuỳ chọn: ``poll_ready()`` trả message đã có sẵn hoặc None NGAY (không chờ). Dùng để lấp batch mà không làm
    # chậm message đang chờ. Transport không cài thì batch chỉ dùng ``poll()`` cho message đầu tiên của lô.


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _dlq(message: Message, code: str, detail: str, started: float, now: datetime, review_key: str | None) -> Outcome:
    record = {
        "schema_version": DLQ_SCHEMA_VERSION,
        "stage": DLQ_STAGE,
        "error_code": code,
        "error_message": detail[:ERROR_MESSAGE_MAX_CHARS],
        "review_key": review_key,
        "message_key": message.key,
        "failed_at": now.isoformat(),
        "original_value": message.value.decode("utf-8", errors="replace"),
    }
    value = json.dumps(record, ensure_ascii=False).encode("utf-8")
    return Outcome("dlq", message.key or review_key, value, code, time.perf_counter() - started)


def _schema_detail(exc: ValidationError) -> str:
    return "; ".join(f"{'.'.join(str(p) for p in e['loc']) or '<root>'} {e['msg']}" for e in exc.errors()[:3])


def handle_message(core: AbsaCore, message: Message, clock: Callable[[], datetime] = _utc_now) -> Outcome:
    """Xử lý một message. Ném LLMTransientError để worker không publish và không commit."""
    started = time.perf_counter()
    try:
        review = ReviewInput.model_validate_json(message.value)
    except ValidationError as exc:
        key = None
        try:
            raw = json.loads(message.value)
            key = raw.get("review_key") if isinstance(raw, dict) else None
        except (ValueError, UnicodeDecodeError):
            pass
        code = "invalid_json" if any(e["type"] == "json_invalid" for e in exc.errors()) else "invalid_request"
        return _dlq(message, code, _schema_detail(exc), started, clock(), key if isinstance(key, str) else None)

    if message.key is not None and message.key != review.review_key:
        detail = f"message key {message.key!r} khác review_key {review.review_key!r}"
        return _dlq(message, "key_mismatch", detail, started, clock(), review.review_key)

    try:
        result = core.analyze(review)
    except PredictionSetMismatchError as exc:
        return _dlq(message, "prediction_set_mismatch", str(exc), started, clock(), review.review_key)

    value = result.model_dump_json().encode("utf-8")
    return Outcome("result", review.review_key, value, result.status.value, time.perf_counter() - started)


@dataclass
class RunStats:
    consumed: int = 0
    published_results: int = 0
    published_dlq: int = 0
    committed: int = 0
    by_status: Counter = field(default_factory=Counter)
    stopped_on_transient: str | None = None  # message chưa commit, sẽ được giao lại

    def as_dict(self) -> dict:
        return {
            "consumed": self.consumed,
            "published_results": self.published_results,
            "published_dlq": self.published_dlq,
            "committed": self.committed,
            "by_status": dict(sorted(self.by_status.items())),
            "stopped_on_transient": self.stopped_on_transient,
        }


def run_worker(
    core: AbsaCore,
    transport: Transport,
    *,
    max_messages: int | None = None,
    on_outcome: Callable[[Message, Outcome], None] | None = None,
    clock: Callable[[], datetime] = _utc_now,
    concurrency: int = 1,
) -> RunStats:
    """Vòng lặp poll -> xử lý -> publish -> commit. Dừng khi hết message, đủ max_messages hoặc gặp lỗi tạm thời.

    ``concurrency`` = số request chạy đồng thời tới model (nên bằng ``max_num_seqs`` của vLLM). Cửa sổ trượt:
    request nào xong thì lấy message mới ngay (không chờ cả lô), nên GPU luôn có đủ ``concurrency`` request.
    Publish + commit vẫn theo đúng thứ tự poll; lỗi tạm thời ở message nào thì message đó và các message sau
    không được publish/commit (sẽ được giao lại)."""
    if concurrency < 1:
        raise ValueError("concurrency phải >= 1")
    stats = RunStats()
    poll_ready = getattr(transport, "poll_ready", None)
    window: deque[tuple[Message, Future]] = deque()  # theo thứ tự poll; đầu hàng chờ publish/commit
    max_window = concurrency * 4  # giới hạn số kết quả xong nhưng chưa commit (chờ message đầu hàng)

    def room_for_more() -> bool:
        running = sum(1 for _m, f in window if not f.done())
        return (
            running < concurrency
            and len(window) < max_window
            and (max_messages is None or stats.consumed < max_messages)
        )

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        exhausted = False
        while True:
            while not exhausted and room_for_more():
                if window:
                    message = poll_ready() if poll_ready is not None else None
                    if message is None:
                        break
                else:
                    message = transport.poll()
                    if message is None:
                        exhausted = True
                        break
                stats.consumed += 1
                window.append((message, pool.submit(handle_message, core, message, clock)))
            if not window:
                break
            message, future = window[0]
            if not future.done():
                wait([f for _m, f in window if not f.done()], return_when=FIRST_COMPLETED)
                continue
            window.popleft()
            try:
                outcome = future.result()
            except LLMTransientError as exc:
                stats.stopped_on_transient = f"{exc.__class__.__name__}: {exc}"[:ERROR_MESSAGE_MAX_CHARS]
                for _m, f in window:
                    f.cancel()
                return stats
            transport.publish(outcome)  # exception -> không commit message này và các message sau
            if outcome.kind == "result":
                stats.published_results += 1
            else:
                stats.published_dlq += 1
            stats.by_status[outcome.status] += 1
            if on_outcome is not None:
                on_outcome(message, outcome)
            transport.commit(message)
            stats.committed += 1
    return stats
