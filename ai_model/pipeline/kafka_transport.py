"""Adapter Kafka và JSONL Transport cho AI Worker (Role 3).

Đảm bảo ngữ nghĩa giao nhận at-least-once:
- Consumer tắt auto-commit (``enable_auto_commit=False``).
- Chỉ commit offset của đúng message vừa xử lý xong (``offset + 1`` trên đúng partition).
- Gói ``kafka-python`` chỉ được import lười khi chạy Kafka thật, nên unit test và chế độ
  ``--mode jsonl`` không cần broker hay thư viện Kafka.
"""

from __future__ import annotations

import json
import os
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from src.worker import Message, Outcome

TOPIC_REQUESTS_LIVE = "absa.requests.live.v1"
TOPIC_REQUESTS_BULK = "absa.requests.bulk.v1"
TOPIC_RESULTS = "absa.results.v1"
TOPIC_DLQ = "pipeline.dlq.v1"


@dataclass(frozen=True)
class TopicMessage:
    topic: str
    partition: int
    offset: int
    key: str | None
    value: bytes


class ProducerLike(Protocol):
    def send(self, topic: str, key: str | None, value: bytes) -> None: ...

    def flush(self) -> None: ...

    def close(self) -> None: ...


class ConsumerLike(Protocol):
    def poll_one(self, timeout_ms: int = 1000) -> TopicMessage | None: ...

    def commit_message(self, msg: TopicMessage) -> None: ...

    def close(self) -> None: ...


@dataclass
class InMemoryBroker:
    """Broker giả lập trên RAM dùng cho unit test adapter Kafka."""

    topics: dict[str, list[TopicMessage]] = field(default_factory=dict)
    committed: dict[tuple[str, str, int], int] = field(default_factory=dict)

    def publish(self, topic: str, key: str | None, value: bytes) -> TopicMessage:
        queue = self.topics.setdefault(topic, [])
        msg = TopicMessage(topic=topic, partition=0, offset=len(queue), key=key, value=value)
        queue.append(msg)
        return msg

    def messages(self, topic: str) -> list[TopicMessage]:
        return list(self.topics.get(topic, ()))


class InMemoryProducer:
    def __init__(self, broker: InMemoryBroker):
        self.broker = broker

    def send(self, topic: str, key: str | None, value: bytes) -> None:
        self.broker.publish(topic, key, value)

    def flush(self) -> None:
        return None

    def close(self) -> None:
        return None


class InMemoryConsumer:
    """Đọc từng message theo thứ tự ưu tiên topic, tôn trọng offset đã commit của group."""

    def __init__(self, broker: InMemoryBroker, topics: Sequence[str], group_id: str):
        self.broker = broker
        self.topics = tuple(topics)
        self.group_id = group_id
        self._cursors: dict[str, int] = {t: broker.committed.get((group_id, t, 0), 0) for t in self.topics}

    def poll_one(self, timeout_ms: int = 1000) -> TopicMessage | None:
        del timeout_ms
        for topic in self.topics:
            queue = self.broker.topics.get(topic, ())
            cursor = self._cursors.get(topic, 0)
            if cursor < len(queue):
                msg = queue[cursor]
                self._cursors[topic] = cursor + 1
                return msg
        return None

    def commit_message(self, msg: TopicMessage) -> None:
        self.broker.committed[(self.group_id, msg.topic, msg.partition)] = msg.offset + 1

    def close(self) -> None:
        return None


class InMemoryWorkerTransport:
    """Cài đặt ``src.worker.Transport`` trên ``InMemoryBroker``."""

    def __init__(
        self,
        broker: InMemoryBroker,
        *,
        request_topics: Sequence[str] = (TOPIC_REQUESTS_LIVE, TOPIC_REQUESTS_BULK),
        result_topic: str = TOPIC_RESULTS,
        dlq_topic: str = TOPIC_DLQ,
        group_id: str = "ai-worker",
    ):
        self.consumer = InMemoryConsumer(broker, request_topics, group_id)
        self.producer = InMemoryProducer(broker)
        self.result_topic = result_topic
        self.dlq_topic = dlq_topic

    def poll(self) -> Message | None:
        msg = self.consumer.poll_one(0)
        if msg is None:
            return None
        return Message(key=msg.key, value=msg.value, ref=msg)

    def poll_ready(self) -> Message | None:
        """Message đã fetch sẵn (hoặc fetch không chờ), None ngay nếu chưa có: lấp batch mà không trễ."""
        msg = self.consumer.poll_one(timeout_ms=0)
        return None if msg is None else Message(key=msg.key, value=msg.value, ref=msg)

    def publish(self, outcome: Outcome) -> None:
        topic = self.result_topic if outcome.kind == "result" else self.dlq_topic
        self.producer.send(topic, outcome.key, outcome.value)

    def commit(self, message: Message) -> None:
        self.consumer.commit_message(message.ref)


class KafkaProducerClient:
    """Producer đồng bộ: chỉ trả về khi broker đã ack ghi nhận message."""

    def __init__(
        self,
        bootstrap_servers: str,
        *,
        acks: str = "all",
        request_timeout_s: float = 30.0,
        _producer: Any = None,
    ):
        self.request_timeout_s = request_timeout_s
        if _producer is not None:
            self._producer = _producer
        else:
            from kafka import KafkaProducer

            self._producer = KafkaProducer(bootstrap_servers=bootstrap_servers, acks=acks)

    def send(self, topic: str, key: str | None, value: bytes) -> None:
        key_bytes = key.encode("utf-8") if key is not None else None
        future = self._producer.send(topic, key=key_bytes, value=value)
        future.get(timeout=self.request_timeout_s)

    def flush(self) -> None:
        self._producer.flush()

    def close(self) -> None:
        self._producer.flush()
        self._producer.close()


class KafkaConsumerClient:
    """Consumer tắt auto-commit, giữ buffer riêng theo topic để ưu tiên live trước bulk."""

    def __init__(
        self,
        bootstrap_servers: str,
        topics: Sequence[str],
        group_id: str,
        *,
        auto_offset_reset: str = "earliest",
        max_poll_records: int = 1,
        _consumer: Any = None,
    ):
        self.topics = tuple(topics)
        self.max_poll_records = max_poll_records
        self._buffers: dict[str, deque[TopicMessage]] = {t: deque() for t in self.topics}
        if _consumer is not None:
            self._consumer = _consumer
        else:
            from kafka import KafkaConsumer

            self._consumer = KafkaConsumer(
                *self.topics,
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                enable_auto_commit=False,
                auto_offset_reset=auto_offset_reset,
                max_poll_records=max_poll_records,
            )

    def _pop_priority(self) -> TopicMessage | None:
        for topic in self.topics:
            buf = self._buffers[topic]
            if buf:
                return buf.popleft()
        return None

    def poll_one(self, timeout_ms: int = 1000) -> TopicMessage | None:
        buffered = self._pop_priority()
        if buffered is not None:
            return buffered
        records_by_tp = self._consumer.poll(timeout_ms=timeout_ms, max_records=self.max_poll_records)
        if not records_by_tp:
            return None
        for tp, records in records_by_tp.items():
            buf = self._buffers.setdefault(tp.topic, deque())
            for rec in records:
                key = rec.key.decode("utf-8", errors="replace") if isinstance(rec.key, bytes) else rec.key
                buf.append(
                    TopicMessage(
                        topic=tp.topic,
                        partition=tp.partition,
                        offset=rec.offset,
                        key=key,
                        value=rec.value,
                    )
                )
        return self._pop_priority()

    def commit_message(self, msg: TopicMessage) -> None:
        from kafka.structs import OffsetAndMetadata, TopicPartition

        tp = TopicPartition(msg.topic, msg.partition)
        self._consumer.commit(offsets={tp: OffsetAndMetadata(msg.offset + 1, "")})

    def close(self) -> None:
        self._consumer.close()


class KafkaWorkerTransport:
    """Cài đặt ``src.worker.Transport`` cho Kafka thật (publish ack xong mới commit)."""

    def __init__(
        self,
        consumer: ConsumerLike,
        producer: ProducerLike,
        *,
        result_topic: str = TOPIC_RESULTS,
        dlq_topic: str = TOPIC_DLQ,
        poll_timeout_ms: int = 1000,
        max_empty_polls: int | None = 3,
    ):
        self.consumer = consumer
        self.producer = producer
        self.result_topic = result_topic
        self.dlq_topic = dlq_topic
        self.poll_timeout_ms = poll_timeout_ms
        self.max_empty_polls = max_empty_polls

    def poll(self) -> Message | None:
        empty_polls = 0
        while True:
            msg = self.consumer.poll_one(timeout_ms=self.poll_timeout_ms)
            if msg is not None:
                return Message(key=msg.key, value=msg.value, ref=msg)
            empty_polls += 1
            if self.max_empty_polls is not None and empty_polls >= self.max_empty_polls:
                return None

    def publish(self, outcome: Outcome) -> None:
        topic = self.result_topic if outcome.kind == "result" else self.dlq_topic
        self.producer.send(topic, outcome.key, outcome.value)

    def commit(self, message: Message) -> None:
        self.consumer.commit_message(message.ref)


class JsonlRequestTransport:
    """Transport đọc file JSONL ``absa_request_v1`` có sẵn (bàn giao offline từ DI) và ghi kết quả/DLQ.

    Không sửa hay làm sạch text; giữ nguyên ``commits.log`` để resume đúng dòng chưa xử lý.
    """

    def __init__(self, input_jsonl: Path, out_dir: Path):
        self.input_jsonl = Path(input_jsonl)
        self.out_dir = Path(out_dir)
        self.out_dir.mkdir(parents=True, exist_ok=True)

        commits_path = self.out_dir / "commits.log"
        committed: set[int] = set()
        if commits_path.exists():
            committed = {int(s.strip()) for s in commits_path.read_text(encoding="utf-8").splitlines() if s.strip()}

        self._items: list[tuple[int, str | None, bytes]] = []
        raw_lines = [line for line in self.input_jsonl.read_text(encoding="utf-8").splitlines() if line.strip()]
        for idx, line in enumerate(raw_lines):
            if idx in committed:
                continue
            key: str | None = None
            try:
                parsed = json.loads(line)
                if isinstance(parsed, dict) and isinstance(parsed.get("review_key"), str):
                    key = parsed["review_key"]
            except ValueError:
                pass
            self._items.append((idx, key, line.encode("utf-8")))
        self._pos = 0

    @property
    def remaining(self) -> int:
        """Số dòng chưa commit còn phải xử lý (dùng cho thanh tiến độ)."""
        return len(self._items) - self._pos

    def poll(self) -> Message | None:
        if self._pos >= len(self._items):
            return None
        idx, key, value = self._items[self._pos]
        self._pos += 1
        return Message(key=key, value=value, ref=idx)

    def poll_ready(self) -> Message | None:
        return self.poll()  # file: next line is always ready

    def publish(self, outcome: Outcome) -> None:
        name = "results.jsonl" if outcome.kind == "result" else "dlq.jsonl"
        with (self.out_dir / name).open("a", encoding="utf-8") as fh:
            fh.write(outcome.value.decode("utf-8") + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def commit(self, message: Message) -> None:
        with (self.out_dir / "commits.log").open("a", encoding="utf-8") as fh:
            fh.write(f"{message.ref}\n")
            fh.flush()
            os.fsync(fh.fileno())
