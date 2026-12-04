"""Demo streaming: đẩy 1 batch review replay (15% mới nhất của tập gốc) qua toàn bộ pipeline lên Neon.

    python run_demo_replay.py                      # batch kế tiếp, 200 review (mặc định)
    python run_demo_replay.py --batch-size 100     # batch nhỏ hơn
    python run_demo_replay.py --skip-ai            # chỉ tới Gold (review hiện trên web, chưa có aspect)
    # dọn sau demo (lệnh đầy đủ được in ở cuối mỗi lần chạy):
    python data_engineer/src/demo_revert.py --snapshot-file data/demo_replay/baseline_snapshot.json \
        --batch-id 'prod_replay_%' revert

Các bước (giống luồng Kafka thật, nhưng không cần Kafka/Docker):
  1. Bronze   : lấy N review kế tiếp của phần replay (sau review replay cuối cùng đã có trên Neon), bọc sự kiện
                y như kafka_producer --mode replay (batch_id prod_replay_<ts>_bNNN), ghi de_lakehouse.bronze_raw_reviews
                (chỉ review của sản phẩm Anker trong danh mục), lưu sự kiện ra data/demo_replay/<batch_id>.jsonl
  2. Silver   : Spark Job 1 --source file --sink pg (làm sạch, lọc Anker chính hãng + 5 nhóm, upsert Silver)
  3. Gold     : demo_scheduler --mode replay (chỉ sync review live mới, build lại Gold ~10 s) -> review hiện trên web
  4. AI       : run_bulk_offline export --only-missing -> infer -> upload (vLLM đang chạy, vd. scripts.share_llm)
  5. Gold     : demo_scheduler lần nữa -> aspect, mart, alert cập nhật

Lần chạy đầu chụp snapshot trạng thái sạch (data/demo_replay/baseline_snapshot.json); các lần sau giữ nguyên file
đó để revert về đúng trạng thái trước demo.

Biến môi trường (không ghi ra đĩa): DATABASE_URL (Neon, bắt buộc), ABSA_LLM_API_KEY (khi vLLM bật key),
RAW_REVIEWS_FILE (đường dẫn raw_reviews_sample.jsonl), JAVA_HOME (Java 17; tự dò nếu chưa đặt).
Python: chạy script này bằng môi trường có psycopg2 + confluent_kafka + pyspark; --de-python cần psycopg (v3),
--ai-python cần môi trường của ai_model (mặc định cùng python với script).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
INGESTION_SRC = ROOT / "ingestion" / "src"
DE_SRC = ROOT / "data_engineer" / "src"
OUT_DIR = ROOT / "data" / "demo_replay"  # data/ nằm trong .gitignore
DEFAULT_RAW = ROOT.parent / "drive_data" / "Data" / "raw data (json)" / "raw_reviews_sample.jsonl"
BACKFILL_RATIO = 0.85  # = kafka_producer --backfill-ratio
JAVA17_CANDIDATES = ("/usr/lib/jvm/java-17-openjdk-amd64", "/usr/lib/jvm/java-1.17.0-openjdk-amd64")

T0 = time.perf_counter()


def log(msg: str) -> None:
    print(f"[{datetime.now():%H:%M:%S} +{time.perf_counter() - T0:5.1f}s] {msg}", flush=True)


def run(cmd: list[str], *, cwd: Path, env: dict[str, str] | None = None, stdout_only: bool = False) -> str:
    """Chạy 1 bước, dừng cả script nếu bước đó lỗi. Trả về output (stdout, hoặc stdout + stderr)."""
    proc = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True)
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout[-4000:] + proc.stderr[-4000:])
        sys.exit(f"Bước lỗi (exit {proc.returncode}): {' '.join(cmd[:3])} ...")
    return proc.stdout if stdout_only else proc.stdout + proc.stderr


def json_block(stdout: str) -> dict:
    """Khối JSON nhiều dòng (json.dumps indent=2) mà run_bulk_offline/worker in ra stdout."""
    lines = stdout.splitlines()
    start = next(i for i, line in enumerate(lines) if line == "{")
    end = next(i for i in range(len(lines) - 1, start, -1) if lines[i] == "}")
    return json.loads("\n".join(lines[start : end + 1]))


def scheduler_cycle(de_python: str, retries: int = 24) -> str:
    """1 lượt demo_scheduler --mode replay; nếu tiến trình khác đang giữ lock thì chờ 5 s rồi thử lại."""
    for _ in range(retries):
        out = run([de_python, "demo_scheduler.py", "--cycles", "1", "--mode", "replay"], cwd=DE_SRC)
        if "Bỏ qua lượt này" not in out:
            if "LỖI" in out:
                sys.exit(out)
            return "\n".join(line for line in out.splitlines() if line.startswith(("[SYNC", "[GOLD")))
        log("scheduler khác đang giữ lock, chờ 5 s ...")
        time.sleep(5)
    sys.exit("Không lấy được lock scheduler sau 2 phút: tắt các demo_scheduler khác rồi chạy lại.")


def build_bronze_batch(raw_file: Path, batch_size: int, dsn: str) -> tuple[str, Path, dict]:
    sys.path.insert(0, str(INGESTION_SRC))
    import psycopg2
    from common_config import TOPIC_RAW
    from kafka_producer import BronzeRawWriter, load_sorted_reviews_with_hash, wrap_raw_event

    pairs = load_sorted_reviews_with_hash(raw_file)
    replay = pairs[int(len(pairs) * BACKFILL_RATIO):]
    conn = psycopg2.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT raw_hash, batch_id FROM de_lakehouse.bronze_raw_reviews WHERE batch_id LIKE 'prod_replay_%%'"
            )
            sent = dict(cur.fetchall())
        # Batch kế tiếp bắt đầu sau review replay cuối cùng đã có trên Neon (review không thuộc danh mục không vào
        # Bronze, nên lấy vị trí lớn nhất có trong Bronze chứ không đếm số dòng).
        start = max((i + 1 for i, (_, h) in enumerate(replay) if h in sent), default=0)
        chunk = replay[start:start + batch_size]
        if not chunk:
            sys.exit(f"Đã hết phần replay ({len(replay):,} review). Revert để chạy lại từ đầu.")
        batch_no = len({b for b in sent.values()}) + 1
        batch_id = f"prod_replay_{datetime.now(UTC):%Y%m%d_%H%M%S}_b{batch_no:03d}"
        events_file = OUT_DIR / f"{batch_id}.jsonl"
        bronze = BronzeRawWriter(conn, TOPIC_RAW)
        with events_file.open("w", encoding="utf-8") as fh:
            for rec, raw_hash in chunk:
                ev = wrap_raw_event(rec, batch_id=batch_id, is_test=False)
                bronze.add(rec, ev, raw_hash)
                fh.write(json.dumps(ev, ensure_ascii=False) + "\n")
        bronze.flush()
    finally:
        conn.close()
    day = lambda ms: datetime.fromtimestamp(ms / 1000, UTC).date()  # noqa: E731
    ts = [int(rec["timestamp"]) for rec, _ in chunk]
    return batch_id, events_file, {
        "events": len(chunk), "bronze": bronze.inserted, "not_in_catalog": bronze.skipped_no_product,
        "replay_position": f"{start:,}-{start + len(chunk):,}/{len(replay):,}",
        "dates": f"{day(min(ts))} -> {day(max(ts))}",
    }


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--batch-size", type=int, default=200)
    p.add_argument("--reviews-file", type=Path, default=Path(os.getenv("RAW_REVIEWS_FILE") or DEFAULT_RAW))
    p.add_argument("--snapshot-file", type=Path, default=OUT_DIR / "baseline_snapshot.json")
    p.add_argument("--de-python", default=sys.executable, help="Python có psycopg (v3) cho data_engineer/src")
    p.add_argument("--ai-python", default=sys.executable, help="Python của ai_model (infer)")
    p.add_argument("--llm-target", default="local", help="local | server (ai_model/conf/llm_targets.yaml)")
    p.add_argument("--skip-ai", action="store_true", help="Dừng sau bước Gold đầu (không chạy AI)")
    args = p.parse_args()

    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        sys.exit("Thiếu DATABASE_URL (Neon).")
    if not args.reviews_file.exists():
        sys.exit(f"Không thấy file raw: {args.reviews_file} (đặt RAW_REVIEWS_FILE hoặc --reviews-file)")
    if not os.environ.get("JAVA_HOME"):
        java17 = next((j for j in JAVA17_CANDIDATES if Path(j).exists()), None)
        if java17:
            os.environ["JAVA_HOME"] = java17  # Spark 3.5 không chạy với Java mặc định mới (21+)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    os.environ["PYTHONUNBUFFERED"] = "1"

    if not args.snapshot_file.exists():
        run([args.de_python, "demo_revert.py", "--snapshot-file", str(args.snapshot_file), "snapshot"], cwd=DE_SRC)
        log(f"Đã chụp snapshot trạng thái sạch -> {args.snapshot_file}")

    log(f"1/5 Bronze: {args.batch_size} review replay kế tiếp")
    batch_id, events_file, info = build_bronze_batch(args.reviews_file, args.batch_size, dsn)
    log(f"    batch_id={batch_id} | {json.dumps(info, ensure_ascii=False)}")

    log("2/5 Silver: Spark Job 1 (file -> làm sạch -> Silver)")
    out = run(
        [sys.executable, "src/spark_job1_cleaning.py", "--source", "file", "--input", str(events_file),
         "--products-source", "pg", "--sink", "pg", "--checkpoint-dir", str(OUT_DIR / "ckpt_job1")],
        cwd=ROOT / "ingestion", env={**os.environ, "BRONZE_DSN": dsn},
    )  # fmt: skip
    keep = [line.split("| ")[-1] for line in out.splitlines() if "PG sink" in line or "Batch xong" in line]
    log("    " + " | ".join(keep))

    log("3/5 Gold: scheduler replay (review mới hiện trên web, chưa có aspect)")
    log("    " + scheduler_cycle(args.de_python).replace("\n", "\n    "))
    if args.skip_ai:
        log("--skip-ai: dừng ở đây.")
    else:
        log("4/5 AI: export review thiếu kết quả -> infer -> upload")
        out = run([sys.executable, "run_bulk_offline.py", "export", "--only-missing"], cwd=ROOT)
        log("    " + next((line for line in out.splitlines() if line.startswith("Xong")), out[-200:]))
        out = run([args.ai_python, "run_bulk_offline.py", "infer", "--llm-target", args.llm_target],
                  cwd=ROOT, stdout_only=True)  # fmt: skip
        status = json_block(out)["worker"]
        log(f"    infer: {status['by_status']} | dlq={status['published_dlq']}")
        up = json_block(run([sys.executable, "run_bulk_offline.py", "upload"], cwd=ROOT, stdout_only=True))
        log(f"    upload: {up['written']} kết quả, {up['aspects']} aspect, chưa khớp={up['unmatched_no_revision']}")

        log("5/5 Gold: scheduler replay (aspect, mart, alert)")
        log("    " + scheduler_cycle(args.de_python).replace("\n", "\n    "))

    log(f"Xong batch {batch_id}. Dọn sau demo:")
    print(
        f"  python data_engineer/src/demo_revert.py --snapshot-file {args.snapshot_file} "
        "--batch-id 'prod_replay_%' revert"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
