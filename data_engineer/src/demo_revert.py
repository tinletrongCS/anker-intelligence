from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sync_silver_to_public_gold as sync_mod

DEFAULT_SNAP = Path("demo_baseline_snapshot.json")
DEFAULT_BATCH = "demo_test_live"


def _fetch_counts(cur: psycopg.Cursor) -> dict[str, int]:
    cur.execute(
        """
        SELECT
            COALESCE((SELECT MAX(product_id) FROM public.dim_product), 0),
            COALESCE((SELECT MAX(review_id) FROM public.review), 0),
            COALESCE((SELECT MAX(revision_id) FROM public.review_revision), 0),
            COALESCE((SELECT MAX(prediction_id) FROM public.absa_prediction), 0),
            COALESCE((SELECT MAX(run_id) FROM public.pipeline_run), 0),
            (SELECT COUNT(*) FROM de_lakehouse.bronze_raw_reviews),
            (SELECT COUNT(*) FROM public.silver_reviews_clean),
            (SELECT COUNT(*) FROM public.dim_product),
            (SELECT COUNT(*) FROM public.review),
            (SELECT COUNT(*) FROM public.review_revision),
            (SELECT COUNT(*) FROM public.absa_prediction)
        """
    )
    keys = [
        "max_product_id", "max_review_id", "max_revision_id", "max_prediction_id", "max_run_id",
        "count_bronze", "count_silver", "count_dim_product", "count_review", "count_revision", "count_absa",
    ]
    return dict(zip(keys, cur.fetchone()))


def cmd_snapshot(dsn: str, snap_path: Path) -> None:
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            snap = _fetch_counts(cur)
    snap_path.write_text(json.dumps(snap, indent=2), encoding="utf-8")
    print(f"[SNAPSHOT] Đã lưu mốc chuẩn -> {snap_path}")
    print(json.dumps(snap, indent=2))


def cmd_seed_test(dsn: str, batch_id: str) -> None:
    """Nạp 3 review giả lập vào cả Bronze và Silver để test Scheduler + Revert."""
    now_utc = datetime.now(timezone.utc)
    # Ngày review nằm trong tuần cuối của tập backfill (dữ liệu tới 23/08/2021). Nếu dùng now(), mốc thời gian Gold
    # (anchor_date = ngày review mới nhất) nhảy sang hôm nay -> kỳ 28 ngày/tuần chỉ còn 3 review demo, trang cảnh báo trống.
    # fetched_at vẫn = now() để data_as_of trên dashboard cập nhật.
    review_ts = datetime(2021, 8, 22, 12, 0, tzinfo=timezone.utc)
    samples = [
        ("demo_test_key_001", "Overheating while charging", "The charger gets extremely hot after 15 minutes.", 1),
        ("demo_test_key_002", "Too warm and slow", "Build quality feels solid, but the heat issue worries me.", 2),
        ("demo_test_key_003", "Compact and reliable", "Very compact size for travel and charges quickly.", 5),
    ]
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            for rkey, title, body, rating in samples:
                payload = json.dumps(
                    {"review_key": rkey, "asin": "B07THHQMHM", "title": title, "text": body, "rating": rating}
                )
                raw_hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()
                cur.execute(
                    """
                    INSERT INTO de_lakehouse.bronze_raw_reviews (
                        raw_hash, event_id, parent_asin, asin, review_timestamp_ms, payload, batch_id,
                        ingest_timestamp, source_topic
                    )
                    VALUES (%s, %s, 'B07THHQMHM', 'B07THHQMHM', %s, %s::jsonb, %s, %s, 'reviews.raw.v1')
                    ON CONFLICT (raw_hash) DO NOTHING
                    """,
                    (
                        raw_hash, str(uuid.uuid5(uuid.NAMESPACE_DNS, rkey)), int(review_ts.timestamp() * 1000),
                        payload, batch_id, now_utc,
                    ),
                )

                full_text = f"{title}. {body}"
                chash = hashlib.md5(full_text.encode("utf-8")).hexdigest()
                cur.execute(
                    """
                    INSERT INTO public.silver_reviews_clean (
                        review_key, event_id, product_key, parent_asin, asin,
                        brand_normalized, category_id, raw_product_category, product_title,
                        rating, review_title_clean, review_text_clean, full_text_for_nlp,
                        content_hash, has_text, review_created_at, fetched_at, batch_id, ingest_mode
                    )
                    VALUES (
                        %s, %s, 'amazon:B07THHQMHM', 'B07THHQMHM', 'B07THHQMHM',
                        'Anker', 'wired_charger', 'Chargers', 'Anker Demo Charger',
                        %s, %s, %s, %s, %s, TRUE, %s, %s, %s, 'live'
                    )
                    ON CONFLICT (review_key) DO NOTHING
                    """,
                    (rkey, str(uuid.uuid5(uuid.NAMESPACE_DNS, rkey)), rating, title, body, full_text, chash, review_ts, now_utc, batch_id),
                )
        conn.commit()
    print(f"[SEED] Đã nạp 3 review test (batch_id='{batch_id}') vào Bronze & Silver.")


SCHEDULER_LOCK_KEY = 987654321  # = demo_scheduler.LOCK_KEY: không xoá khi scheduler đang chạy một lượt


def cmd_revert(dsn: str, snap_path: Path, batch_id: str, prediction_set_id: str | None, dry_run: bool = False) -> None:
    """Xoá đúng các review của batch demo (theo review_key), không xoá theo "id > snapshot".

    Xoá theo id dễ xoá nhầm: review/revision thật vào sau lúc snapshot (replay, Gold rebuild tạo revision mới cho
    review cũ) cũng có id lớn hơn. --batch-id nhận mẫu LIKE, ví dụ 'prod_replay_%' cho các batch replay.
    Snapshot chỉ còn dùng để đối soát sau khi xoá và dọn dim_product/pipeline_run mồ côi.
    """
    if not snap_path.exists():
        sys.exit(f"Không tìm thấy file snapshot: {snap_path}. Hãy chạy 'snapshot' trước.")
    snap = json.loads(snap_path.read_text(encoding="utf-8"))

    with psycopg.connect(dsn) as conn:
        ps_id = sync_mod.get_active_prediction_set(conn, prediction_set_id)

        # 1. Xóa dữ liệu test ở ABSA, Operational, Silver, Bronze: 1 transaction, theo review_key của batch demo
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (SCHEDULER_LOCK_KEY,))
            if not cur.fetchone()[0]:
                sys.exit("demo_scheduler đang chạy một lượt (giữ lock): dừng scheduler rồi chạy lại revert.")
            cur.execute(
                """
                SELECT review_key FROM public.silver_reviews_clean WHERE batch_id LIKE %(b)s
                UNION SELECT review_key FROM public.silver_reviews_filtered WHERE batch_id LIKE %(b)s
                """,
                {"b": batch_id},
            )
            keys = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT review_id FROM public.review WHERE review_key = ANY(%s)", (keys,))
            review_ids = [r[0] for r in cur.fetchall()]
            cur.execute(
                "SELECT p.prediction_id FROM public.absa_prediction p JOIN public.review_revision rr"
                " ON rr.revision_id = p.revision_id WHERE rr.review_id = ANY(%s)",
                (review_ids,),
            )
            pred_ids = [r[0] for r in cur.fetchall()]
            cur.execute("DELETE FROM public.absa_aspect WHERE prediction_id = ANY(%s)", (pred_ids,))
            d_asp = cur.rowcount
            cur.execute("DELETE FROM public.absa_prediction WHERE prediction_id = ANY(%s)", (pred_ids,))
            d_pred = cur.rowcount
            cur.execute("UPDATE public.review SET current_revision_id = NULL WHERE review_id = ANY(%s)", (review_ids,))
            cur.execute("DELETE FROM public.review_revision WHERE review_id = ANY(%s)", (review_ids,))
            d_rr = cur.rowcount
            cur.execute("DELETE FROM public.review WHERE review_id = ANY(%s)", (review_ids,))
            d_rev = cur.rowcount
            cur.execute("DELETE FROM public.silver_reviews_clean WHERE batch_id LIKE %s", (batch_id,))
            d_sil = cur.rowcount
            cur.execute("DELETE FROM public.silver_reviews_filtered WHERE batch_id LIKE %s", (batch_id,))
            cur.execute("DELETE FROM de_lakehouse.bronze_raw_reviews WHERE batch_id LIKE %s", (batch_id,))
            d_brz = cur.rowcount
        summary = f"bronze={d_brz}, silver={d_sil}, review={d_rev}, revision={d_rr}, absa={d_pred}, aspect={d_asp}"
        if dry_run:
            conn.rollback()
            print(f"[DRY-RUN] Sẽ xoá (batch_id LIKE '{batch_id}', {len(keys)} review_key) -> {summary}. Chưa ghi gì.")
            return
        conn.commit()
        print(f"[REVERT 1/3] Đã xóa test (batch_id LIKE '{batch_id}', {len(keys)} review_key) -> {summary}")

        # 2. Rebuild Gold để chuyển toàn bộ khóa ngoại (product_id, run_id) về dữ liệu chuẩn
        stats = sync_mod.build_and_publish_gold(conn, ps_id)
        print(f"[REVERT 2/3] Đã dựng lại Gold -> run_id={stats['run_id']} | rows_in={stats['rows_in']:,} | alert={stats['alert']:,}")

        # 3. Dọn dim_product & pipeline_run phát sinh từ phiên test (không còn bảng Gold nào tham chiếu)
        with conn.cursor() as cur:
            cur.execute(
                """
                DELETE FROM public.dim_product dp
                WHERE dp.product_id > %s
                  AND NOT EXISTS (SELECT 1 FROM public.review r WHERE r.product_id = dp.product_id)
                  AND NOT EXISTS (SELECT 1 FROM public.mart_review_window m WHERE m.product_id = dp.product_id)
                  AND NOT EXISTS (SELECT 1 FROM public.mart_aspect_window m WHERE m.product_id = dp.product_id)
                  AND NOT EXISTS (SELECT 1 FROM public.alert a WHERE a.product_id = dp.product_id)
                """,
                (snap["max_product_id"],),
            )
            d_prod = cur.rowcount
            cur.execute(
                """
                DELETE FROM public.pipeline_run pr
                WHERE pr.run_id > %s
                  AND NOT EXISTS (SELECT 1 FROM public.mart_review_window m WHERE m.run_id = pr.run_id)
                  AND NOT EXISTS (SELECT 1 FROM public.mart_aspect_window m WHERE m.run_id = pr.run_id)
                  AND NOT EXISTS (SELECT 1 FROM public.alert a WHERE a.run_id = pr.run_id)
                """,
                (snap["max_run_id"],),
            )
            d_run = cur.rowcount
            conn.commit()
            cur_counts = _fetch_counts(cur)

        print(f"[REVERT 3/3] Đã dọn mồ côi -> dim_product={d_prod}, pipeline_run={d_run}")

    # 4. Đối soát 100% cả 3 tầng
    checks = ["count_bronze", "count_silver", "count_dim_product", "count_review", "count_revision", "count_absa"]
    mismatches = [f"{k}: hiện tại={cur_counts[k]} != chuẩn={snap[k]}" for k in checks if cur_counts[k] != snap[k]]
    if mismatches:
        raise SystemExit("REVERT CÒN LỆCH: " + "; ".join(mismatches))
    print(
        f"[OK] REVERT THÀNH CÔNG 100% -> bronze={cur_counts['count_bronze']:,} | "
        f"silver={cur_counts['count_silver']:,} | dim_product={cur_counts['count_dim_product']:,} | "
        f"review={cur_counts['count_review']:,} | revision={cur_counts['count_revision']:,} | absa={cur_counts['count_absa']:,}"
    )


def main() -> None:
    p = argparse.ArgumentParser(description="Quản lý Snapshot & Revert cho Demo (Bronze -> Silver -> Gold).")
    p.add_argument("--pg-dsn", default=os.getenv("DATABASE_URL") or os.getenv("POSTGRES_DSN"))
    p.add_argument("--snapshot-file", type=Path, default=DEFAULT_SNAP)
    p.add_argument("--batch-id", default=DEFAULT_BATCH)
    p.add_argument("--prediction-set-id", default=None)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("snapshot", help="Chụp mốc chuẩn trước khi chạy demo.")
    sub.add_parser("seed-test", help="Nạp 3 review mẫu vào Bronze & Silver để test.")
    p_rev = sub.add_parser("revert", help="Xóa dữ liệu test ở cả 3 tầng và dựng lại Gold.")
    p_rev.add_argument("--dry-run", action="store_true", help="Chỉ đếm số dòng sẽ xoá, rollback, không dựng lại Gold.")
    args = p.parse_args()

    if not args.pg_dsn:
        sys.exit("Thiếu --pg-dsn hoặc biến môi trường DATABASE_URL.")

    if args.cmd == "snapshot":
        cmd_snapshot(args.pg_dsn, args.snapshot_file)
    elif args.cmd == "seed-test":
        cmd_seed_test(args.pg_dsn, args.batch_id)
    elif args.cmd == "revert":
        cmd_revert(args.pg_dsn, args.snapshot_file, args.batch_id, args.prediction_set_id, args.dry_run)


if __name__ == "__main__":
    main()
