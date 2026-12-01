"""Vertical slice cục bộ: review Silver của DE -> absa_request_v1 -> AI worker -> absa_result_v1 -> Silver-ready.

Đây KHÔNG phải tích hợp Kafka. Transport là file JSONL (``JsonlTransport``) chạy đúng vòng lặp của ``src/worker.py``.
Kafka chưa chạy được trên máy này (xem report AI-IMPL-03 mục F).

Đầu vào: JSONL theo payload topic ``silver.anker.reviews.clean.v1`` của DE
(origin/data_engineer@1a84668, data_engineer/src/bronze_silver_kafka_pg.py). Router R1 (Silver -> absa.requests)
chưa có, nên ``to_request`` ở đây là bản thay thế cục bộ:
- text gửi AI = ``review_text_clean`` nguyên văn. KHÔNG gửi title (title tự sinh "Five Stars" làm lộ rating) và
  KHÔNG gửi rating.
- ``content_hash``: dùng field ``content_hash`` nếu upstream có (contract delta đề xuất); nếu không thì tự tính
  ``sha256:<hex>`` trên đúng text gửi AI. Giá trị tự tính KHÔNG trùng ``review_revision.content_hash`` mà DE ghi
  (md5 của full_text_for_nlp), nên chưa join được với PostgreSQL.
- ``has_text = false`` -> không gửi AI (not_applicable).

Silver-ready (``build_silver``) theo đúng ngữ nghĩa E02 của DE: revision hiện hành = fetched_at mới nhất của mỗi
review_key; kết quả khớp theo (review_key, content_hash, prediction_set_id); aspect chỉ lấy từ kết quả ``ok``.

    python -m eval.vertical_slice --run-id VS1 --backend fake-empty          # không GPU, kết quả GIẢ
    python -m eval.vertical_slice --run-id VS2 --backend vllm --launch       # Qwen thật qua vLLM
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from collections import Counter
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from src.contracts import REQUEST_SCHEMA_VERSION
from src.core import AbsaCore
from src.llm_client import ChatClient, Completion
from src.settings import load_settings
from src.worker import Message, Outcome, run_worker

AI_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = AI_ROOT / "eval" / "fixtures" / "vertical_slice_silver_clean.jsonl"
SILVER_LAYER = "silver_clean"


# ---------------------------------------------------------------------------
# 1. Router thay thế: Silver clean -> absa_request_v1
# ---------------------------------------------------------------------------


def request_identity(record: dict) -> tuple[str, str, bool]:
    """(review_key, content_hash, content_hash_from_upstream) của một bản ghi Silver."""
    text = record.get("review_text_clean") or ""
    upstream = record.get("content_hash")
    if isinstance(upstream, str) and upstream.strip():
        return record["review_key"], upstream, True
    return record["review_key"], "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest(), False


def to_request(record: dict) -> dict | None:
    """Payload absa_request_v1, hoặc None nếu review không có text (không gửi AI)."""
    if record.get("layer") != SILVER_LAYER:
        raise ValueError(f"không phải bản ghi {SILVER_LAYER}: {record.get('layer')!r}")
    text = record.get("review_text_clean") or ""
    if not record.get("has_text") or not text.strip():
        return None
    review_key, content_hash, _ = request_identity(record)
    payload = {
        "schema_version": REQUEST_SCHEMA_VERSION,
        "review_key": review_key,
        "content_hash": content_hash,
        "category_id": record.get("category_id"),
        "text": text,
    }
    if record.get("event_id"):
        payload["event_id"] = record["event_id"]
    return payload


# ---------------------------------------------------------------------------
# 2. Transport JSONL (thay cho Kafka khi chạy cục bộ)
# ---------------------------------------------------------------------------


@dataclass
class JsonlTransport:
    """Đọc request từ danh sách, ghi results.jsonl / dlq.jsonl, ghi offset đã commit vào commits.log."""

    requests: list[dict]
    out_dir: Path
    _next: int = 0
    committed: list[int] = field(default_factory=list)

    def poll(self) -> Message | None:
        if self._next >= len(self.requests):
            return None
        payload = self.requests[self._next]
        message = Message(
            key=payload.get("review_key"), value=json.dumps(payload, ensure_ascii=False).encode(), ref=self._next
        )
        self._next += 1
        return message

    def publish(self, outcome: Outcome) -> None:
        name = "results.jsonl" if outcome.kind == "result" else "dlq.jsonl"
        with (self.out_dir / name).open("a", encoding="utf-8") as fh:
            fh.write(outcome.value.decode("utf-8") + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def commit(self, message: Message) -> None:
        self.committed.append(message.ref)
        with (self.out_dir / "commits.log").open("a", encoding="utf-8") as fh:
            fh.write(f"{message.ref}\n")


# ---------------------------------------------------------------------------
# 3. Silver-ready join (để kiểm tra, không thay pipeline Spark của R2)
# ---------------------------------------------------------------------------

_OK = "ok"


def _pick_result(results: Iterable[dict]) -> dict | None:
    """Một kết quả cho (review_key, content_hash, prediction_set_id): ok thắng lỗi, rồi predicted_at mới nhất."""
    best = None
    for r in results:
        rank = (r["status"] == _OK, r["predicted_at"])
        if best is None or rank > (best["status"] == _OK, best["predicted_at"]):
            best = r
    return best


def _dlq_identity(record: dict) -> tuple[str | None, str | None]:
    try:
        original = json.loads(record.get("original_value") or "")
    except ValueError:
        return record.get("review_key"), None
    if not isinstance(original, dict):
        return record.get("review_key"), None
    return original.get("review_key") or record.get("review_key"), original.get("content_hash")


def build_silver(
    silver_clean: list[dict], results: list[dict], dlq: list[dict], prediction_set_id: str
) -> tuple[list[dict], list[dict]]:
    """(silver_reviews, silver_review_aspects). Chạy lại với dữ liệu trùng không làm tăng số dòng."""
    current: dict[str, dict] = {}
    for record in silver_clean:
        key = record["review_key"]
        rank = (record.get("fetched_at") or "", request_identity(record)[1], record.get("event_id") or "")
        if key not in current or rank > current[key]["_rank"]:
            current[key] = {**record, "_rank": rank}

    by_identity: dict[tuple[str, str], list[dict]] = {}
    for r in results:
        if r["prediction_set_id"] == prediction_set_id:
            by_identity.setdefault((r["review_key"], r["content_hash"]), []).append(r)
    rejected: dict[tuple[str | None, str | None], dict] = {}
    for d in dlq:
        rejected.setdefault(_dlq_identity(d), d)

    reviews: list[dict] = []
    aspects: list[dict] = []
    for key in sorted(current):
        record = current[key]
        review_key, content_hash, upstream_hash = request_identity(record)
        text = record.get("review_text_clean") or ""
        result = _pick_result(by_identity.get((review_key, content_hash), []))
        dlq_hit = rejected.get((review_key, content_hash))
        if not record.get("has_text") or not text.strip():
            status, error = "not_applicable", None
        elif result is not None:
            status, error = result["status"], result.get("error_message")
        elif dlq_hit is not None:
            status, error = "rejected", f"{dlq_hit['error_code']}: {dlq_hit['error_message']}"
        else:
            status, error = "pending", None
        predictions = result["predictions"] if (result is not None and status == _OK) else []
        reviews.append(
            {
                "review_key": review_key,
                "product_key": record.get("product_key"),
                "category_id": record.get("category_id"),
                "content_hash": content_hash,
                "content_hash_from_upstream": upstream_hash,
                "original_text": text,  # = text AI nhận; evidence là lát cắt của chuỗi này
                "prediction_set_id": prediction_set_id,
                "status": status,
                "error_message": error,
                "predicted_at": result["predicted_at"] if result is not None else None,
                "aspect_count": len(predictions),
                "predictions": predictions,
            }
        )
        for p in predictions:
            evidence = p.get("evidence_text")
            aspects.append(
                {
                    "review_key": review_key,
                    "content_hash": content_hash,
                    "category_id": record.get("category_id"),
                    "product_key": record.get("product_key"),
                    "prediction_set_id": prediction_set_id,
                    "aspect_id": p["aspect_id"],
                    "sentiment": p["sentiment"],
                    "evidence_text": evidence,
                    "evidence_grounded": p["evidence_grounded"],
                    "evidence_in_original_text": bool(evidence) and evidence in text,
                }
            )
    return reviews, aspects


def silver_checks(reviews: list[dict], aspects: list[dict]) -> dict:
    """Bất biến của Silver-ready; mọi giá trị phải True."""
    keys = [r["review_key"] for r in reviews]
    aspect_keys = [(a["review_key"], a["content_hash"], a["prediction_set_id"], a["aspect_id"]) for a in aspects]
    ok_keys = {r["review_key"] for r in reviews if r["status"] == _OK}
    per_review = Counter(a["review_key"] for a in aspects)
    return {
        "one_row_per_review": len(keys) == len(set(keys)),
        "one_row_per_review_aspect_set": len(aspect_keys) == len(set(aspect_keys)),
        "aspects_only_from_ok": all(a["review_key"] in ok_keys for a in aspects),
        "aspect_count_matches": all(per_review.get(r["review_key"], 0) == r["aspect_count"] for r in reviews),
        "grounded_evidence_in_original_text": all(
            a["evidence_in_original_text"] for a in aspects if a["evidence_grounded"]
        ),
    }


# ---------------------------------------------------------------------------
# 4. Chạy
# ---------------------------------------------------------------------------


class FakeEmptyBackend:
    """Backend GIẢ: luôn trả {"predictions": []}. Chỉ kiểm transport/contract, không phải model."""

    def complete(self, messages, response_format, max_tokens) -> Completion:
        return Completion('{"predictions": []}', "stop", "FAKE", 0, 0, 0.0, 1)


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def write_jsonl(path: Path, rows: Iterable[dict]) -> None:
    path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, int(round(q * (len(ordered) - 1))))], 3)


def summarize(silver_clean, requests, results, dlq, stats, latencies, reviews, aspects) -> dict:
    preds = [p for r in results if r["status"] == _OK for p in r["predictions"]]
    invalid_json = sum(
        1
        for r in results
        if r["status"] == "invalid_output"
        and (r.get("error_message") or "").startswith(("malformed_json", "schema_error", "truncated_output"))
    )
    return {
        "input_records": len(silver_clean),
        "sent_to_ai": len(requests),
        "skipped_no_text": len(silver_clean) - len(requests),
        "worker": stats.as_dict(),
        "results": len(results),
        "dlq": len(dlq),
        "status_counts": dict(Counter(r["status"] for r in results)),
        "inference_failures": sum(1 for r in results if r["status"] != _OK),
        "valid_json_results": len(results) - invalid_json,
        "empty_predictions_ok": sum(1 for r in results if r["status"] == _OK and not r["predictions"]),
        "predictions_total": len(preds),
        "predictions_valid_aspect_ids": len(preds),  # validator đã loại aspect ngoài taxonomy -> invalid_output
        "evidence_grounded": sum(1 for p in preds if p["evidence_grounded"]),
        "evidence_grounding_rate": round(sum(p["evidence_grounded"] for p in preds) / len(preds), 4) if preds else None,
        "latency_s": {
            "p50": _percentile(latencies, 0.5),
            "p95": _percentile(latencies, 0.95),
            "max": max(latencies, default=None),
        },
        "silver_review_rows": len(reviews),
        "silver_aspect_rows": len(aspects),
        "silver_status_counts": dict(Counter(r["status"] for r in reviews)),
        "silver_checks": silver_checks(reviews, aspects),
    }


def run(args: argparse.Namespace) -> dict:
    from eval.bench_serving import GpuSampler, ServerProcess, check_weights, git_state, gpu_static, make_run_dir

    settings = load_settings(environ=os.environ)
    ps_id = settings.prediction_set.prediction_set_id
    silver_clean = read_jsonl(Path(args.input))[: args.limit]
    requests = [r for r in (to_request(rec) for rec in silver_clean) if r is not None]
    run_dir = make_run_dir(args.run_id, root=Path(args.runs_root))
    write_jsonl(run_dir / "requests.jsonl", requests)
    meta = {
        "run_id": args.run_id,
        "backend": args.backend,
        "is_real_model": args.backend == "vllm",
        "transport": "local_jsonl (NOT Kafka)",
        "input": {"path": str(args.input), "sha256": hashlib.sha256(Path(args.input).read_bytes()).hexdigest()},
        "prediction_set": asdict(settings.prediction_set),
        "core": asdict(settings.core),
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "gpu_before": gpu_static() if args.backend == "vllm" else None,
        "git": git_state(),
    }
    summary: dict = {"run_id": args.run_id, "run_dir": str(run_dir), "backend": args.backend}
    server = sampler = client = None
    try:
        if args.backend == "vllm":
            meta["model_manifest_verified"] = check_weights(settings).get("all_verified")
            client = ChatClient(settings.llm)
            sampler = GpuSampler(run_dir / "gpu.csv", interval_s=0.5)
            sampler.start()
            if args.launch:
                server = ServerProcess(run_dir / "server.log", dict(os.environ))
                server.start()
                ready, startup_s = server.wait_ready(client.health, args.startup_timeout)
                summary["startup_s"] = round(startup_s, 1)
                if not ready:
                    summary["status"] = "SERVER_NOT_READY"
                    return summary
            elif not client.health():
                summary["status"] = "SERVER_UNAVAILABLE"
                return summary
            backend = client
        else:
            backend = FakeEmptyBackend()
        core = AbsaCore(settings.taxonomy, backend, settings.core)
        transport = JsonlTransport(requests, run_dir)
        latencies: list[float] = []
        started = time.perf_counter()
        stats = run_worker(core, transport, on_outcome=lambda m, o: latencies.append(o.latency_s))
        summary["wall_s"] = round(time.perf_counter() - started, 2)
        results, dlq = read_jsonl(run_dir / "results.jsonl"), read_jsonl(run_dir / "dlq.jsonl")
        reviews, aspects = build_silver(silver_clean, results, dlq, ps_id)
        write_jsonl(run_dir / "silver_reviews.jsonl", reviews)
        write_jsonl(run_dir / "silver_review_aspects.jsonl", aspects)
        summary.update(summarize(silver_clean, requests, results, dlq, stats, latencies, reviews, aspects))
        # Idempotence: phát lại toàn bộ input + kết quả lần hai không được làm tăng số dòng Silver
        again = build_silver(silver_clean + silver_clean, results + results, dlq + dlq, ps_id)
        summary["replay_idempotent"] = again == (reviews, aspects)
        summary["status"] = "COMPLETED" if stats.stopped_on_transient is None else "STOPPED_ON_TRANSIENT"
        return summary
    finally:
        if server and server.proc and server.proc.poll() is None:
            summary["server_exit_code"] = server.stop()
        if sampler:
            sampler.stop()
            summary["vram_peak_mib"] = sampler.peak_mib
        if client:
            client.close()
        summary["finished_at"] = datetime.now(UTC).isoformat(timespec="seconds")
        (run_dir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        (run_dir / "summary.json").write_text(
            json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--input", default=str(DEFAULT_INPUT))
    parser.add_argument("--backend", choices=["vllm", "fake-empty"], required=True)
    parser.add_argument("--launch", action="store_true", help="tự chạy scripts/serve_vllm.sh")
    parser.add_argument("--startup-timeout", type=float, default=900.0)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--runs-root", default=str(AI_ROOT / "eval" / "runs"))
    summary = run(parser.parse_args(argv))
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0 if summary.get("status") == "COMPLETED" else 1


if __name__ == "__main__":
    sys.exit(main())
