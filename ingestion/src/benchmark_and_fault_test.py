#!/usr/bin/env python3
"""
Step 6: Automated Fault-Injection, Idempotency & Latency Benchmark Suite
========================================================================
Chạy tự động 3 bộ kiểm thử chuẩn Data Engineering trên pipeline thật
(Kafka KRaft -> Cleaning Consumer -> PostgreSQL) và xuất báo cáo:
  - `reports/ingestion_benchmark_report.md`
  - `reports/ingestion_benchmark_report.json`

Các bài test gồm:
  1) Fault-Injection & DLQ Test (`test_fault_...`):
     - Tiêm 16 sự kiện (11 bản ghi lỗi nặng + 3 bản ghi trùng lặp + 1 HTML bẩn + 1 text rỗng).
     - Xác minh 11/11 lỗi vào đúng `ops_dead_letter_events` theo từng `error_code`.
     - Xác minh 3 bản ghi trùng chỉ còn 1 dòng thắng theo luật tie-breaking.
     - Xác minh gỡ sạch HTML (`<br />`, `&#34;`) và fallback `full_text_for_nlp` khi `text=""`.
     - Xác minh cô lập 100% khỏi View `silver_vw_prod_cleaned_reviews` (`0` dòng test lọt vào).
  2) Stress & End-to-End Latency Benchmark (`test_perf_...`):
     - Bơm lô 5.000 bản ghi (tùy chỉnh qua `--stress-count`) với `is_test=True`.
     - Đo throughput (msg/s) và độ trễ `avg_cleaning_latency_ms`, `p50`, `p95`, `p99`
       từ `vw_ingestion_latency_summary`.

Lưu ý trước khi chạy:
  - Đảm bảo `docker compose up -d` và `python src/load_products_meta.py` đã chạy xong.
  - Có thể mở sẵn `python src/cleaning_consumer.py` ở Terminal 1, HOẶC truyền thêm cờ
    `--auto-consumer` để script này tự bật & tắt Cleaning Consumer giúp bạn!

Lệnh chạy mẫu:
  # Cách 1: Nếu Terminal 1 đang chạy `python src/cleaning_consumer.py`
  python src/benchmark_and_fault_test.py --stress-count 5000

  # Cách 2: Chạy trọn gói 1 lệnh (tự bật Cleaning Consumer tạm rồi tự tắt sau khi xong)
  python src/benchmark_and_fault_test.py --stress-count 5000 --auto-consumer

  # Dọn sạch dữ liệu test khỏi PostgreSQL ngay sau khi xuất báo cáo
  python src/benchmark_and_fault_test.py --stress-count 5000 --auto-consumer --cleanup-after
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import psycopg2

from common_config import PgConfig, setup_logger, utc_now_iso


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Bộ Test lỗi (Fault-Injection), Idempotency & Đo độ trễ Ingestion.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--stress-count",
        type=int,
        default=5_000,
        help="Số lượng bản ghi dùng cho Stress & Latency Benchmark.",
    )
    parser.add_argument(
        "--stress-rate",
        type=float,
        default=0.0,
        help="Giới hạn tốc độ bắn stress test (events/s, 0 = tốc độ tối đa).",
    )
    parser.add_argument(
        "--wait-timeout-sec",
        type=float,
        default=60.0,
        help="Thời gian chờ tối đa (giây) để Consumer xử lý xong mỗi bài test.",
    )
    parser.add_argument(
        "--auto-consumer",
        action="store_true",
        help="Tự động khởi chạy `src/cleaning_consumer.py` nền trong lúc test và dừng sau khi xong.",
    )
    parser.add_argument(
        "--cleanup-after",
        action="store_true",
        help="Tự động xóa dữ liệu `is_test=TRUE` của đợt chạy này khỏi PostgreSQL sau khi xuất báo cáo.",
    )
    parser.add_argument(
        "--reports-dir",
        type=Path,
        default=Path("reports"),
        help="Thư mục lưu báo cáo JSON và Markdown.",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser.parse_args(argv)


def run_producer_cmd(args_list: List[str], logger: Any) -> float:
    """Chạy `src/kafka_producer.py` qua subprocess và trả về thời gian thực thi (giây)."""
    cmd = [sys.executable, "src/kafka_producer.py", *args_list]
    logger.info("Đang chạy lệnh: %s", " ".join(cmd))
    t0 = time.perf_counter()
    result = subprocess.run(cmd, check=False)
    elapsed = time.perf_counter() - t0
    if result.returncode != 0:
        raise RuntimeError(f"Producer thoát với mã lỗi {result.returncode}: {' '.join(cmd)}")
    return elapsed


def wait_for_db_stabilization(
    conn: Any,
    sql_count_query: str,
    params: Tuple[Any, ...],
    expected_min: int,
    timeout_sec: float,
    stable_sec: float = 3.0,
) -> int:
    """Chờ đến khi số dòng trong PostgreSQL đạt ngưỡng tối thiểu và ổn định trong `stable_sec` giây."""
    deadline = time.perf_counter() + timeout_sec
    last_count = -1
    stable_since: Optional[float] = None

    while time.perf_counter() < deadline:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute(sql_count_query, params)
            current = int(cur.fetchone()[0])

        now = time.perf_counter()
        if current >= expected_min:
            if current == last_count:
                if stable_since is not None and (now - stable_since) >= stable_sec:
                    return current
            else:
                last_count = current
                stable_since = now
        time.sleep(0.5)

    return max(last_count, 0)


def render_markdown_report(report: Dict[str, Any]) -> str:
    """Xuất báo cáo Fault-Injection & Latency Benchmark ra định dạng Markdown."""
    fault = report["fault_injection_test"]
    stress = report["latency_benchmark"]
    checks = report["assertions"]

    lines: List[str] = [
        "# Ingestion Fault-Injection & Latency Benchmark Report",
        "",
        f"- **Generated at (UTC):** `{report['generated_at_utc']}`",
        f"- **Overall Status:** `{'PASS' if report['all_passed'] else 'FAIL'}`",
        "",
        "## 1. Tổng hợp kết quả kiểm thử (Verification Checklist)",
        "",
        "| # | Hạng mục kiểm thử | Kỳ vọng | Thực tế | Trạng thái |",
        "|---:|---|---|---|---|",
    ]
    for idx, chk in enumerate(checks, start=1):
        status_badge = "PASS" if chk["passed"] else "FAIL"
        lines.append(
            f"| {idx} | {chk['name']} | `{chk['expected']}` | `{chk['actual']}` | **{status_badge}** |"
        )

    lines.extend(
        [
            "",
            "## 2. Kết quả Fault-Injection & Dead-Letter Queue (DLQ)",
            "",
            f"- **Batch ID:** `{fault['batch_id']}` (`is_test = TRUE`)",
            f"- **Tổng sự kiện tiêm vào Kafka:** `16` (11 lỗi nặng + 3 bản ghi trùng khóa + 1 HTML bẩn + 1 text rỗng)",
            f"- **Tổng bản ghi bắt vào DLQ (`ops_dead_letter_events`):** `{fault['dlq_total']}`",
            f"- **Tổng bản ghi sạch ghi vào `silver_fact_cleaned_reviews`:** `{fault['cleaned_total']}`",
            f"- **Số bản ghi test lọt vào View Production (`silver_vw_prod_cleaned_reviews`):** `{fault['prod_view_leak_count']}`",
            "",
            "### Phân loại mã lỗi bắt được trong DLQ",
            "",
            "| `error_code` | Số lượng |",
            "|---|---:|",
        ]
    )
    for err_code, cnt in sorted(fault["dlq_by_error_code"].items()):
        lines.append(f"| `{err_code}` | {cnt} |")

    lines.extend(
        [
            "",
            "### Kiểm chứng Soft Cleaning & Tie-Breaking trên dữ liệu thực tế",
            "",
            f"- **Tie-breaking bản ghi trùng lặp (3 -> 1):** `verified_purchase={fault['dup_winner_verified']}`, `helpful_vote={fault['dup_winner_helpful_vote']}`",
            f"- **Làm sạch HTML (`<br />`, `&#34;`):** `has_raw_html_remaining={fault['html_still_dirty']}`",
            f"- **Fallback review trống text (`text=\"\"`):** `is_empty_text={fault['empty_text_flag']}`, `full_text_for_nlp=\"{fault['empty_text_fallback']}\"`",
            "",
            "## 3. Kết quả Stress Test & Đo độ trễ Ingestion (End-to-End Latency)",
            "",
            f"- **Batch ID:** `{stress['batch_id']}` (`is_test = TRUE`)",
            f"- **Số bản ghi đẩy vào Kafka:** `{stress['target_count']:,}`",
            f"- **Số bản ghi sạch ghi vào PostgreSQL:** `{stress['ingested_rows']:,}` (đã khử trùng lặp nếu có)",
            f"- **Producer Send Elapsed:** `{stress['producer_elapsed_sec']}s` (`{stress['producer_rate_rps']} msg/s`)",
            f"- **End-to-End Pipeline Throughput:** `{stress['e2e_throughput_rps']} rows/s`",
            f"- **Số bản ghi test lọt vào `silver_vw_prod_cleaned_reviews`:** `{stress['prod_view_leak_count']}`",
            "",
            "| Chỉ số độ trễ (Latency Metric) | Giá trị (ms) |",
            "|---|---:|",
            f"| Avg Cleaning Latency (`cleaned_timestamp - ingest_timestamp`) | `{stress['avg_cleaning_latency_ms']}` ms |",
            f"| **P50** End-to-End Latency (`db_written_at - ingest_timestamp`) | `{stress['p50_e2e_latency_ms']}` ms |",
            f"| **P95** End-to-End Latency (`db_written_at - ingest_timestamp`) | `{stress['p95_e2e_latency_ms']}` ms |",
            f"| **P99** End-to-End Latency (`db_written_at - ingest_timestamp`) | `{stress['p99_e2e_latency_ms']}` ms |",
            "",
            "## 4. Lệnh SQL dọn dữ liệu Test sau khi chụp báo cáo",
            "",
            "```sql",
            "DELETE FROM silver_fact_cleaned_reviews WHERE is_test = TRUE AND batch_id LIKE 'test_%';",
            "DELETE FROM ops_dead_letter_events WHERE is_test = TRUE AND (batch_id LIKE 'test_%' OR batch_id IS NULL);",
            "```",
            "",
        ]
    )
    return "\n".join(lines)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    logger = setup_logger("benchmark_and_fault_test", log_level=args.log_level, log_file=Path("logs/benchmark_test.log"))
    pg_cfg = PgConfig()

    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    fault_batch_id = f"test_fault_{ts_tag}"
    rate_label = f"{int(args.stress_rate)}rps" if args.stress_rate > 0 else "maxrps"
    perf_batch_id = f"test_perf_{rate_label}_{ts_tag}"

    consumer_proc: Optional[subprocess.Popen[Any]] = None
    conn = psycopg2.connect(**pg_cfg.to_psycopg_kwargs())

    try:
        # 0. Pre-flight check: de_lakehouse.bronze_dim_products phải có dữ liệu
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM de_lakehouse.bronze_dim_products;")
            prod_count = int(cur.fetchone()[0])
        if prod_count == 0:
            logger.error("Bảng `de_lakehouse.bronze_dim_products` đang rỗng! Chạy `python src/load_products_meta.py` trước.")
            return 1
        logger.info("Pre-flight OK: `de_lakehouse.bronze_dim_products` có %d sản phẩm.", prod_count)

        # Tùy chọn tự bật Cleaning Consumer tạm thời
        if args.auto_consumer:
            logger.info("Đang khởi chạy Cleaning Consumer nền (`--auto-consumer`)...")
            consumer_proc = subprocess.Popen(
                [sys.executable, "src/cleaning_consumer.py", "--batch-size", "500", "--flush-interval-sec", "1.0"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            time.sleep(3.0)

        # =====================================================================
        # TEST SUITE 1: FAULT INJECTION & IDEMPOTENCY
        # =====================================================================
        fault_start_utc = utc_now_iso()
        logger.info("=== [TEST 1] Chạy Fault-Injection Suite (batch_id=%s) ===", fault_batch_id)
        run_producer_cmd(["--mode", "fault", "--batch-id", fault_batch_id], logger)

        logger.info("Đang chờ Cleaning Consumer xử lý 16 sự kiện fault-injection...")
        dlq_found = wait_for_db_stabilization(
            conn,
            """
            SELECT COUNT(*) FROM ops_dead_letter_events
            WHERE batch_id = %s
               OR (error_code = 'ERR_JSON_PARSE' AND is_test = TRUE AND failed_at_utc >= %s::timestamptz)
            """,
            (fault_batch_id, fault_start_utc),
            expected_min=11,
            timeout_sec=args.wait_timeout_sec,
            stable_sec=2.5,
        )
        cleaned_found = wait_for_db_stabilization(
            conn,
            "SELECT COUNT(*) FROM silver_fact_cleaned_reviews WHERE batch_id = %s",
            (fault_batch_id,),
            expected_min=3,
            timeout_sec=args.wait_timeout_sec,
            stable_sec=2.0,
        )

        # Truy vấn chi tiết kết quả Test 1
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT error_code, COUNT(*)
                FROM ops_dead_letter_events
                WHERE batch_id = %s
                   OR (error_code = 'ERR_JSON_PARSE' AND is_test = TRUE AND failed_at_utc >= %s::timestamptz)
                GROUP BY error_code
                """,
                (fault_batch_id, fault_start_utc),
            )
            dlq_by_code = {row[0]: int(row[1]) for row in cur.fetchall()}

            cur.execute(
                "SELECT COUNT(*) FROM silver_vw_prod_cleaned_reviews WHERE batch_id = %s",
                (fault_batch_id,),
            )
            fault_prod_leak = int(cur.fetchone()[0])

            # Kiểm tra tie-breaking trên bản ghi trùng lặp
            cur.execute(
                """
                SELECT verified_purchase, helpful_vote
                FROM silver_fact_cleaned_reviews
                WHERE batch_id = %s AND user_id LIKE 'TEST_DUP_%%'
                """,
                (fault_batch_id,),
            )
            dup_row = cur.fetchone()
            dup_winner_verified = bool(dup_row[0]) if dup_row else False
            dup_winner_helpful = int(dup_row[1]) if dup_row else -1

            # Kiểm tra gỡ HTML
            cur.execute(
                """
                SELECT review_title_clean, review_text_clean
                FROM silver_fact_cleaned_reviews
                WHERE batch_id = %s AND user_id LIKE 'TEST_HTML_%%'
                """,
                (fault_batch_id,),
            )
            html_row = cur.fetchone()
            html_still_dirty = True
            if html_row:
                combined_html = f"{html_row[0]} {html_row[1]}"
                html_still_dirty = any(tok in combined_html for tok in ("<b", "</b>", "<br", "&#34;"))

            # Kiểm tra empty_text fallback
            cur.execute(
                """
                SELECT is_empty_text, full_text_for_nlp
                FROM silver_fact_cleaned_reviews
                WHERE batch_id = %s AND user_id LIKE 'TEST_EMPTY_%%'
                """,
                (fault_batch_id,),
            )
            empty_row = cur.fetchone()
            empty_flag = bool(empty_row[0]) if empty_row else False
            empty_fallback = str(empty_row[1]) if empty_row else ""

        # =====================================================================
        # TEST SUITE 2: STRESS & LATENCY BENCHMARK
        # =====================================================================
        logger.info(
            "=== [TEST 2] Chạy Stress & Latency Benchmark (count=%d, batch_id=%s) ===",
            args.stress_count,
            perf_batch_id,
        )
        producer_elapsed = run_producer_cmd(
            [
                "--mode", "stress",
                "--limit", str(args.stress_count),
                "--rate", str(args.stress_rate),
                "--batch-id", perf_batch_id,
            ],
            logger,
        )

        logger.info("Đang chờ Cleaning Consumer ghi xong lô stress test vào PostgreSQL...")
        # Cho phép một số rất nhỏ bản ghi trùng lặp tự nhiên trong slice đầu (~0.6%)
        expected_min_stress = max(1, int(args.stress_count * 0.95))
        ingested_stress = wait_for_db_stabilization(
            conn,
            "SELECT COUNT(*) FROM silver_fact_cleaned_reviews WHERE batch_id = %s",
            (perf_batch_id,),
            expected_min=expected_min_stress,
            timeout_sec=max(args.wait_timeout_sec, 90.0),
            stable_sec=3.0,
        )

        conn.rollback()
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    total_rows,
                    EXTRACT(EPOCH FROM (last_db_write_utc - first_ingest_utc)) AS span_sec,
                    avg_cleaning_latency_ms,
                    p50_e2e_latency_ms,
                    p95_e2e_latency_ms,
                    p99_e2e_latency_ms
                FROM vw_ingestion_latency_summary
                WHERE batch_id = %s
                """,
                (perf_batch_id,),
            )
            lat_row = cur.fetchone()

            cur.execute(
                "SELECT COUNT(*) FROM silver_vw_prod_cleaned_reviews WHERE batch_id = %s",
                (perf_batch_id,),
            )
            stress_prod_leak = int(cur.fetchone()[0])

        if lat_row:
            total_rows_lat = int(lat_row[0])
            span_sec = max(float(lat_row[1] or 0.001), 0.001)
            avg_clean_ms = float(lat_row[2] or 0.0)
            p50_ms = float(lat_row[3] or 0.0)
            p95_ms = float(lat_row[4] or 0.0)
            p99_ms = float(lat_row[5] or 0.0)
            e2e_throughput = round(total_rows_lat / span_sec, 2)
        else:
            total_rows_lat = ingested_stress
            avg_clean_ms = p50_ms = p95_ms = p99_ms = 0.0
            e2e_throughput = 0.0

        # =====================================================================
        # ASSERTIONS & REPORT GENERATION
        # =====================================================================
        assertions = [
            {
                "name": "DLQ bắt đủ 11/11 bản ghi lỗi nặng",
                "expected": "11",
                "actual": str(dlq_found),
                "passed": dlq_found == 11,
            },
            {
                "name": "Idempotency & Soft-Clean giữ đúng 3 dòng hợp lệ (3 trùng -> 1)",
                "expected": "3",
                "actual": str(cleaned_found),
                "passed": cleaned_found == 3,
            },
            {
                "name": "Tie-breaking giữ bản ghi verified_purchase=TRUE & helpful_vote=5",
                "expected": "verified=True, helpful=5",
                "actual": f"verified={dup_winner_verified}, helpful={dup_winner_helpful}",
                "passed": dup_winner_verified and dup_winner_helpful == 5,
            },
            {
                "name": "Gỡ sạch thẻ HTML (<br />, <b>) và entity (&#34;)",
                "expected": "html_still_dirty=False",
                "actual": f"html_still_dirty={html_still_dirty}",
                "passed": not html_still_dirty,
            },
            {
                "name": "Fallback title cho review trống text (is_empty_text=TRUE)",
                "expected": "is_empty_text=True, non-empty fallback",
                "actual": f"is_empty_text={empty_flag}, fallback_len={len(empty_fallback)}",
                "passed": empty_flag and len(empty_fallback) > 0,
            },
            {
                "name": "Cô lập 100% dữ liệu test khỏi View silver_vw_prod_cleaned_reviews",
                "expected": "0 rows leaked",
                "actual": f"{fault_prod_leak + stress_prod_leak} rows leaked",
                "passed": (fault_prod_leak + stress_prod_leak) == 0,
            },
            {
                "name": f"Stress benchmark nạp thành công >=95% lô {args.stress_count:,} bản ghi",
                "expected": f">={expected_min_stress:,}",
                "actual": f"{total_rows_lat:,}",
                "passed": total_rows_lat >= expected_min_stress,
            },
        ]

        all_passed = all(a["passed"] for a in assertions)

        report: Dict[str, Any] = {
            "generated_at_utc": utc_now_iso(),
            "all_passed": all_passed,
            "assertions": assertions,
            "fault_injection_test": {
                "batch_id": fault_batch_id,
                "dlq_total": dlq_found,
                "dlq_by_error_code": dlq_by_code,
                "cleaned_total": cleaned_found,
                "prod_view_leak_count": fault_prod_leak,
                "dup_winner_verified": dup_winner_verified,
                "dup_winner_helpful_vote": dup_winner_helpful,
                "html_still_dirty": html_still_dirty,
                "empty_text_flag": empty_flag,
                "empty_text_fallback": empty_fallback,
            },
            "latency_benchmark": {
                "batch_id": perf_batch_id,
                "target_count": args.stress_count,
                "ingested_rows": total_rows_lat,
                "producer_elapsed_sec": round(producer_elapsed, 2),
                "producer_rate_rps": round(args.stress_count / max(producer_elapsed, 0.001), 2),
                "e2e_throughput_rps": e2e_throughput,
                "avg_cleaning_latency_ms": avg_clean_ms,
                "p50_e2e_latency_ms": p50_ms,
                "p95_e2e_latency_ms": p95_ms,
                "p99_e2e_latency_ms": p99_ms,
                "prod_view_leak_count": stress_prod_leak,
            },
        }

        args.reports_dir.mkdir(parents=True, exist_ok=True)
        json_path = args.reports_dir / "ingestion_benchmark_report.json"
        md_path = args.reports_dir / "ingestion_benchmark_report.md"

        with json_path.open("w", encoding="utf-8") as fjson:
            json.dump(report, fjson, ensure_ascii=False, indent=2)
        with md_path.open("w", encoding="utf-8") as fmd:
            fmd.write(render_markdown_report(report))

        logger.info("Đã xuất báo cáo JSON: %s", json_path)
        logger.info("Đã xuất báo cáo Markdown: %s", md_path)

        # Dọn dẹp nếu bật --cleanup-after
        if args.cleanup_after:
            logger.info("Cờ --cleanup-after được bật: Đang dọn dữ liệu test của đợt chạy này...")
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM silver_fact_cleaned_reviews WHERE is_test = TRUE AND batch_id IN (%s, %s)",
                    (fault_batch_id, perf_batch_id),
                )
                cur.execute(
                    """
                    DELETE FROM ops_dead_letter_events
                    WHERE is_test = TRUE
                      AND (batch_id IN (%s, %s) OR (error_code = 'ERR_JSON_PARSE' AND failed_at_utc >= %s::timestamptz))
                    """,
                    (fault_batch_id, perf_batch_id, fault_start_utc),
                )
            conn.commit()
            logger.info("Đã dọn sạch dữ liệu test khỏi PostgreSQL.")

        # In tóm tắt ra console
        print("\n" + "=" * 78)
        print(f"BENCHMARK & FAULT-INJECTION SUMMARY | OVERALL: {'PASS' if all_passed else 'FAIL'}")
        print("=" * 78)
        for chk in assertions:
            tag = "[PASS]" if chk["passed"] else "[FAIL]"
            print(f"  {tag} {chk['name']:<55} | actual={chk['actual']}")
        print("-" * 78)
        print(
            f"  Latency (n={total_rows_lat:,}): "
            f"avg_clean={avg_clean_ms}ms | P50={p50_ms}ms | P95={p95_ms}ms | P99={p99_ms}ms | "
            f"E2E={e2e_throughput} rows/s"
        )
        print("=" * 78 + "\n")

        return 0 if all_passed else 1

    finally:
        if consumer_proc is not None:
            logger.info("Đang dừng Cleaning Consumer nền...")
            consumer_proc.terminate()
            try:
                consumer_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                consumer_proc.kill()
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
