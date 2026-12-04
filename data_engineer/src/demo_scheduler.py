from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sync_silver_to_public_gold as sync_mod

LOCK_KEY = 987654321


def run_once(
    pg_dsn: str, silver_dsn: str | None, prediction_set_id: str | None, gold_only: bool, mode: str = "replay"
) -> None:
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
            if not cur.fetchone()[0]:
                print("[SCHEDULER] Bỏ qua lượt này: tiến trình khác đang giữ lock đồng bộ.")
                return
        try:
            ps_id = sync_mod.get_active_prediction_set(conn, prediction_set_id)
            if not gold_only:
                silver_table = sync_mod.SILVER_TABLE
                if silver_dsn and silver_dsn != pg_dsn:
                    n_stage = sync_mod.stage_silver_from(silver_dsn, conn, mode == "replay")
                    silver_table = sync_mod.STAGE_TABLE
                    print(f"[STAGE] copied {n_stage:,} Silver rows")
                n_prod, n_rev = sync_mod.sync_silver_to_public_operational(conn, False, silver_table, mode)
                if silver_table == sync_mod.STAGE_TABLE:
                    with conn.cursor() as cur:
                        cur.execute(f"DROP TABLE IF EXISTS {sync_mod.STAGE_TABLE}")
                    conn.commit()
                print(f"[SYNC {mode}] dim_product={n_prod:,} | review={n_rev:,}")

            if mode == "replay" and not gold_only and not sync_mod.gold_is_stale(conn, ps_id):
                print("[GOLD] Không có review/kết quả AI mới từ lần build trước -> bỏ qua.")
                return

            stats = sync_mod.build_and_publish_gold(conn, ps_id)
            print(
                f"[GOLD] run_id={stats['run_id']} | ps={ps_id} | rows_in={stats['rows_in']:,} | "
                f"mrw={stats['mrw']:,} | maw={stats['maw']:,} | alert={stats['alert']:,}"
            )
        finally:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
            conn.commit()


def main() -> None:
    p = argparse.ArgumentParser(description="Scheduler đồng bộ Silver -> Operational & Gold.")
    p.add_argument("--pg-dsn", default=os.getenv("DATABASE_URL") or os.getenv("POSTGRES_DSN"))
    p.add_argument("--silver-dsn", default=os.getenv("SILVER_DSN"))
    p.add_argument("--prediction-set-id", default=None)
    p.add_argument("--interval", type=int, default=30, help="Thời gian nghỉ (giây) SAU KHI xong mỗi lượt.")
    p.add_argument("--cycles", type=int, default=0, help="0 = chạy liên tục; >0 = chạy số lượt cố định.")
    p.add_argument("--gold-only", action="store_true")
    p.add_argument(
        "--mode",
        choices=sync_mod.SYNC_MODES,
        default="replay",
        help="replay (mặc định): chỉ đồng bộ review live/replay mới, bỏ qua Gold khi không có gì mới. "
        "backfill: đồng bộ toàn bộ Silver như sync_silver_to_public_gold.py.",
    )
    args = p.parse_args()

    if not args.pg_dsn:
        sys.exit("Thiếu --pg-dsn hoặc biến môi trường DATABASE_URL.")

    cycle = 0
    print(f"[SCHEDULER] Khởi động (mode={args.mode}, nghỉ {args.interval}s giữa các lượt, cycles={'∞' if args.cycles == 0 else args.cycles}).")
    try:
        while args.cycles == 0 or cycle < args.cycles:
            cycle += 1
            t0 = time.time()
            print(f"\n[SCHEDULER #{cycle} | {datetime.now().strftime('%H:%M:%S')}] Bắt đầu...")
            try:
                run_once(args.pg_dsn, args.silver_dsn, args.prediction_set_id, args.gold_only, args.mode)
                print(f"[SCHEDULER #{cycle}] Hoàn tất trong {time.time() - t0:.1f}s.")
            except Exception as exc:
                print(f"[SCHEDULER #{cycle}] LỖI sau {time.time() - t0:.1f}s: {exc}")

            if args.cycles == 0 or cycle < args.cycles:
                print(f"[SCHEDULER] Chờ {args.interval}s tới lượt tiếp theo...")
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\n[SCHEDULER] Đã dừng an toàn.")


if __name__ == "__main__":
    main()
