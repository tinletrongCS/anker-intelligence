"""Adapter Kafka và transport cho AI Worker (Role 3).

Gói này chỉ nối ``src/worker.py`` với Kafka (hoặc file JSONL ``absa_request_v1``),
không chứa logic tiền xử lý dữ liệu hay kết nối PostgreSQL của Role 1/Role 2.
"""

from .kafka_transport import (
    TOPIC_DLQ,
    TOPIC_REQUESTS_BULK,
    TOPIC_REQUESTS_LIVE,
    TOPIC_RESULTS,
    KafkaWorkerTransport,
)

__all__ = [
    "KafkaWorkerTransport",
    "TOPIC_DLQ",
    "TOPIC_REQUESTS_BULK",
    "TOPIC_REQUESTS_LIVE",
    "TOPIC_RESULTS",
]
