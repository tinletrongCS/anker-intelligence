"""Unit test cho pipeline.kafka_transport: thứ tự ưu tiên live/bulk, publish trước commit, offset+1, JSONL resume."""

import ast
import json
import sys
import types
from dataclasses import dataclass

import pytest

from pipeline.kafka_transport import (
    TOPIC_DLQ,
    TOPIC_REQUESTS_BULK,
    TOPIC_REQUESTS_LIVE,
    TOPIC_RESULTS,
    InMemoryBroker,
    InMemoryConsumer,
    InMemoryProducer,
    InMemoryWorkerTransport,
    JsonlRequestTransport,
    KafkaConsumerClient,
    KafkaWorkerTransport,
    TopicMessage,
)
from src.core import AbsaCore
from src.llm_client import Completion, LLMTransientError
from src.worker import run_worker
from tests.conftest import AI_ROOT, TEST_CORE, model_json

FORBIDDEN_DB_IMPORTS = {"psycopg", "psycopg2", "sqlalchemy"}


class _ScriptedBackend:
    def __init__(self, *items):
        self.items = list(items)

    def complete(self, messages, response_format, max_tokens):
        del messages, response_format, max_tokens
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return Completion(item, "stop", "qwen3.5-2b", 100, 10, 0.1, 1)


def test_pipeline_has_no_database_dependency():
    for path in (AI_ROOT / "pipeline").glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                names = [node.module]
            for name in names:
                assert name.split(".")[0] not in FORBIDDEN_DB_IMPORTS, f"{path.name} import {name}"


def test_in_memory_broker_prioritizes_live_and_resumes_from_committed(taxonomy, request_payload):
    broker = InMemoryBroker()
    producer = InMemoryProducer(broker)
    bulk_req = {**request_payload, "review_key": "bulk_1"}
    live_req = {**request_payload, "review_key": "live_1"}

    producer.send(TOPIC_REQUESTS_BULK, "bulk_1", json.dumps(bulk_req).encode())
    producer.send(TOPIC_REQUESTS_LIVE, "live_1", json.dumps(live_req).encode())

    transport = InMemoryWorkerTransport(broker)
    core = AbsaCore(
        taxonomy,
        _ScriptedBackend(
            model_json(("charging_speed", "positive", "Sạc nhanh")),
            model_json(("thermal_behavior", "negative", "nóng")),
        ),
        TEST_CORE,
    )
    stats = run_worker(core, transport)
    assert stats.consumed == 2 and stats.committed == 2

    results = [json.loads(m.value) for m in broker.messages(TOPIC_RESULTS)]
    assert [r["review_key"] for r in results] == ["live_1", "bulk_1"]
    assert broker.committed[("ai-worker", TOPIC_REQUESTS_LIVE, 0)] == 1
    assert broker.committed[("ai-worker", TOPIC_REQUESTS_BULK, 0)] == 1

    # Tạo consumer mới cùng group_id không đọc lại message đã commit
    resumed = InMemoryConsumer(broker, (TOPIC_REQUESTS_LIVE, TOPIC_REQUESTS_BULK), "ai-worker")
    assert resumed.poll_one() is None


def test_kafka_worker_transport_publish_before_commit_and_failure_stops(taxonomy, request_payload):
    events: list[tuple[str, object]] = []

    class _FakeConsumer:
        def __init__(self):
            self.msgs = [
                TopicMessage(
                    TOPIC_REQUESTS_BULK,
                    2,
                    10,
                    "rv_1",
                    json.dumps({**request_payload, "review_key": "rv_1"}).encode(),
                ),
                TopicMessage(
                    TOPIC_REQUESTS_BULK,
                    2,
                    11,
                    "rv_2",
                    json.dumps({**request_payload, "review_key": "rv_2"}).encode(),
                ),
            ]

        def poll_one(self, timeout_ms=1000):
            del timeout_ms
            return self.msgs.pop(0) if self.msgs else None

        def commit_message(self, msg):
            events.append(("commit", (msg.topic, msg.partition, msg.offset + 1)))

        def close(self):
            return None

    class _FakeProducer:
        def __init__(self, fail=False):
            self.fail = fail

        def send(self, topic, key, value):
            del key, value
            if self.fail:
                raise RuntimeError("kafka broker down")
            events.append(("publish", topic))

        def flush(self):
            return None

        def close(self):
            return None

    # Trường hợp 1: Thành công -> publish luôn xảy ra trước commit
    core_ok = AbsaCore(taxonomy, _ScriptedBackend(model_json(), model_json()), TEST_CORE)
    transport_ok = KafkaWorkerTransport(_FakeConsumer(), _FakeProducer(), max_empty_polls=1)
    stats = run_worker(core_ok, transport_ok)
    assert stats.committed == 2
    assert events == [
        ("publish", TOPIC_RESULTS),
        ("commit", (TOPIC_REQUESTS_BULK, 2, 11)),
        ("publish", TOPIC_RESULTS),
        ("commit", (TOPIC_REQUESTS_BULK, 2, 12)),
    ]

    # Trường hợp 2: Publish lỗi -> KHÔNG commit
    events.clear()
    core_fail_pub = AbsaCore(taxonomy, _ScriptedBackend(model_json()), TEST_CORE)
    transport_fail_pub = KafkaWorkerTransport(_FakeConsumer(), _FakeProducer(fail=True), max_empty_polls=1)
    with pytest.raises(RuntimeError, match="broker down"):
        run_worker(core_fail_pub, transport_fail_pub)
    assert events == []

    # Trường hợp 3: LLMTransientError -> KHÔNG publish, KHÔNG commit
    events.clear()
    core_transient = AbsaCore(taxonomy, _ScriptedBackend(LLMTransientError("vLLM 503")), TEST_CORE)
    transport_transient = KafkaWorkerTransport(_FakeConsumer(), _FakeProducer(), max_empty_polls=1)
    stats_transient = run_worker(core_transient, transport_transient)
    assert stats_transient.stopped_on_transient is not None
    assert events == []


def test_kafka_consumer_client_commits_exact_offset_plus_one(monkeypatch):
    @dataclass(frozen=True)
    class _TP:
        topic: str
        partition: int

    @dataclass(frozen=True)
    class _OffsetMeta:
        offset: int
        metadata: str

    @dataclass
    class _Record:
        offset: int
        key: bytes
        value: bytes

    committed_calls: list[dict] = []

    class _FakeRawKafkaConsumer:
        def __init__(self):
            self._polled = False

        def poll(self, timeout_ms=0, max_records=1):
            del timeout_ms, max_records
            if self._polled:
                return {}
            self._polled = True
            return {
                _TP(TOPIC_REQUESTS_BULK, 0): [
                    _Record(41, b"k1", b"v1"),
                    _Record(42, b"k2", b"v2"),
                ],
                _TP(TOPIC_REQUESTS_LIVE, 1): [_Record(7, b"k0", b"v0")],
            }

        def commit(self, offsets):
            committed_calls.append(offsets)

        def close(self):
            return None

    fake_structs = types.ModuleType("kafka.structs")
    fake_structs.TopicPartition = _TP
    fake_structs.OffsetAndMetadata = _OffsetMeta
    monkeypatch.setitem(sys.modules, "kafka", types.ModuleType("kafka"))
    monkeypatch.setitem(sys.modules, "kafka.structs", fake_structs)

    client = KafkaConsumerClient(
        "localhost:9092",
        topics=(TOPIC_REQUESTS_LIVE, TOPIC_REQUESTS_BULK),
        group_id="g1",
        _consumer=_FakeRawKafkaConsumer(),
    )

    m0 = client.poll_one()
    assert m0 is not None and m0.topic == TOPIC_REQUESTS_LIVE and m0.offset == 7
    client.commit_message(m0)

    m1 = client.poll_one()
    assert m1 is not None and m1.topic == TOPIC_REQUESTS_BULK and m1.offset == 41
    client.commit_message(m1)

    # Message offset 42 vẫn ở buffer chưa xử lý -> không bị commit
    assert committed_calls == [
        {_TP(TOPIC_REQUESTS_LIVE, 1): _OffsetMeta(8, "")},
        {_TP(TOPIC_REQUESTS_BULK, 0): _OffsetMeta(42, "")},
    ]
    assert TOPIC_DLQ == "pipeline.dlq.v1"


def test_jsonl_request_transport_writes_and_resumes_from_commits_log(tmp_path, taxonomy, request_payload):
    input_path = tmp_path / "requests.jsonl"
    out_dir = tmp_path / "out"
    r1 = {**request_payload, "review_key": "rv_1"}
    r2 = {**request_payload, "review_key": "rv_bad", "rating": 5}  # field cấm -> DLQ
    r3 = {**request_payload, "review_key": "rv_3"}
    input_path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in (r1, r2, r3)) + "\n",
        encoding="utf-8",
    )

    # Lần 1: xử lý r1, r2 xong gặp transient ở r3 -> r3 không publish, không commit
    backend1 = _ScriptedBackend(
        model_json(("charging_speed", "positive", "Sạc nhanh")),
        LLMTransientError("server restarting"),
    )
    stats1 = run_worker(AbsaCore(taxonomy, backend1, TEST_CORE), JsonlRequestTransport(input_path, out_dir))
    assert (stats1.consumed, stats1.published_results, stats1.published_dlq, stats1.committed) == (3, 1, 1, 2)
    assert stats1.stopped_on_transient is not None
    assert (out_dir / "commits.log").read_text(encoding="utf-8").splitlines() == ["0", "1"]

    # Lần 2: resume đúng từ dòng r3 (index 2), không xử lý lại r1/r2
    backend2 = _ScriptedBackend(model_json(("thermal_behavior", "negative", "nóng")))
    stats2 = run_worker(AbsaCore(taxonomy, backend2, TEST_CORE), JsonlRequestTransport(input_path, out_dir))
    assert (stats2.consumed, stats2.published_results, stats2.published_dlq, stats2.committed) == (1, 1, 0, 1)
    assert stats2.stopped_on_transient is None

    results = [json.loads(line) for line in (out_dir / "results.jsonl").read_text(encoding="utf-8").splitlines()]
    dlq = [json.loads(line) for line in (out_dir / "dlq.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [r["review_key"] for r in results] == ["rv_1", "rv_3"]
    assert [d["review_key"] for d in dlq] == ["rv_bad"]
    assert (out_dir / "commits.log").read_text(encoding="utf-8").splitlines() == ["0", "1", "2"]
