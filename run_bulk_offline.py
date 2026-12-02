import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor, execute_values

PREDICTION_SET_ID = "qwen35_2b_prompt_v1_taxonomy_v2"
ROOT_DIR = Path(__file__).resolve().parent
AI_MODEL_DIR = ROOT_DIR / "ai_model"
OFFLINE_DIR = AI_MODEL_DIR / "tmp_offline"
PENDING_FILE = OFFLINE_DIR / "pending_reviews.jsonl"
REVMAP_FILE = OFFLINE_DIR / "rev_map.json"
ALL_RESULTS_FILE = OFFLINE_DIR / "all_results.jsonl"


def cmd_export():
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        sys.exit("Thiếu biến môi trường DATABASE_URL")

    OFFLINE_DIR.mkdir(parents=True, exist_ok=True)
    print("Đang kéo danh sách review chưa chạy AI từ Neon về máy...")

    with psycopg2.connect(dsn) as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT s.review_key, s.content_hash, s.category_id, s.full_text_for_nlp AS text,
                       rr.revision_id
                FROM public.silver_reviews_clean s
                JOIN public.review r
                  ON r.review_key = s.review_key
                JOIN public.review_revision rr
                  ON rr.review_id = r.review_id AND rr.content_hash = s.content_hash
                WHERE s.has_text = true
                  AND s.content_hash IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM public.absa_prediction p
                      WHERE p.revision_id = rr.revision_id
                        AND p.prediction_set_id = %s
                  )
                """,
                (PREDICTION_SET_ID,),
            )
            rows = cur.fetchall()
    conn.close()

    rev_map = {}
    with PENDING_FILE.open("w", encoding="utf-8") as f:
        for r in rows:
            rev_map[f"{r['review_key']}|{r['content_hash']}"] = r["revision_id"]
            payload = {
                "schema_version": "absa_request_v1",
                "review_key": r["review_key"],
                "content_hash": r["content_hash"],
                "category_id": r["category_id"],
                "text": r["text"],
            }
            f.write(json.dumps(payload, ensure_ascii=False) + "\n")

    with REVMAP_FILE.open("w", encoding="utf-8") as f:
        json.dump(rev_map, f)

    print(f"Xong! Đã xuất {len(rows)} reviews ra {PENDING_FILE}")


def cmd_infer(chunk_size: int, concurrency: int):
    if not os.environ.get("ABSA_LLM_API_KEY"):
        sys.exit("Thiếu biến môi trường ABSA_LLM_API_KEY")
    if not PENDING_FILE.exists():
        sys.exit(f"Chưa có file {PENDING_FILE}. Hãy chạy bước 'export' trước.")

    # Đọc các dòng đã chạy xong trước đó để hỗ trợ resume nếu rớt mạng giữa chừng
    done_keys = set()
    if ALL_RESULTS_FILE.exists():
        with ALL_RESULTS_FILE.open("r", encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    rec = json.loads(line)
                    done_keys.add((rec["review_key"], rec["content_hash"]))
    print(f"Đã có sẵn {len(done_keys)} kết quả local. Bắt đầu chạy phần còn lại...")

    pending_lines = []
    with PENDING_FILE.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            if (rec["review_key"], rec["content_hash"]) not in done_keys:
                pending_lines.append(line)

    total = len(pending_lines)
    if total == 0:
        print("Tất cả review trong pending_reviews.jsonl đã được chạy xong!")
        return

    chunk_work = OFFLINE_DIR / "chunk_work"
    for start in range(0, total, chunk_size):
        chunk = pending_lines[start : start + chunk_size]
        if chunk_work.exists():
            shutil.rmtree(chunk_work)
        chunk_work.mkdir(parents=True, exist_ok=True)

        in_file = chunk_work / "in.jsonl"
        out_dir = chunk_work / "out"
        in_file.write_text("".join(chunk), encoding="utf-8")

        print(f"\n[Chunk {start + 1}..{start + len(chunk)} / {total}] Đang chạy AI (concurrency={concurrency})...")
        cmd = [
            sys.executable, "-m", "pipeline.run_worker",
            "--mode", "jsonl",
            "--backend", "vllm",
            "--llm-target", "server",
            "--concurrency", str(concurrency),
            "--input-jsonl", str(in_file),
            "--out-dir", str(out_dir),
        ]
        res = subprocess.run(cmd, cwd=str(AI_MODEL_DIR))
        if res.returncode != 0:
            sys.exit(f"AI Worker dừng ở chunk {start + 1}. Chạy lại lệnh 'infer' để tiếp tục từ đây.")

        out_file = out_dir / "results.jsonl"
        with out_file.open("r", encoding="utf-8") as src, ALL_RESULTS_FILE.open("a", encoding="utf-8") as dst:
            shutil.copyfileobj(src, dst)

    print(f"\nHoàn tất chạy AI! Toàn bộ kết quả nằm tại: {ALL_RESULTS_FILE}")


def cmd_upload(db_batch: int):
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        sys.exit("Thiếu biến môi trường DATABASE_URL")
    if not ALL_RESULTS_FILE.exists() or not REVMAP_FILE.exists():
        sys.exit("Thiếu file kết quả all_results.jsonl hoặc rev_map.json.")

    with REVMAP_FILE.open("r", encoding="utf-8") as f:
        rev_map = json.load(f)

    records = []
    with ALL_RESULTS_FILE.open("r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                records.append(json.loads(line))

    print(f"Bắt đầu Bulk Upload {len(records)} kết quả lên Neon (lô {db_batch} dòng/query)...")

    total_p = 0
    total_a = 0
    with psycopg2.connect(dsn) as conn:
        with conn.cursor() as cur:
            for start in range(0, len(records), db_batch):
                batch = records[start : start + db_batch]
                pred_rows = []
                aspects_by_rev = {}

                for rec in batch:
                    key = f"{rec['review_key']}|{rec['content_hash']}"
                    rev_id = rev_map.get(key)
                    if rev_id is None:
                        continue
                    pset = rec.get("prediction_set_id", PREDICTION_SET_ID)
                    pred_rows.append((
                        rev_id,
                        pset,
                        rec.get("status", "ok"),
                        rec.get("error_message"),
                        rec.get("predicted_at"),
                    ))
                    aspects_by_rev[rev_id] = rec.get("predictions", [])

                if not pred_rows:
                    continue

                returned = execute_values(
                    cur,
                    """
                    INSERT INTO public.absa_prediction
                        (revision_id, prediction_set_id, status, error_message, predicted_at)
                    VALUES %s
                    ON CONFLICT DO NOTHING
                    RETURNING prediction_id, revision_id
                    """,
                    pred_rows,
                    fetch=True,
                )
                total_p += len(returned)

                aspect_rows = []
                for pred_id, rev_id in returned:
                    for asp in aspects_by_rev.get(rev_id, []):
                        aspect_rows.append((
                            pred_id,
                            asp["aspect_id"],
                            asp["sentiment"],
                            asp.get("evidence_text"),
                            asp.get("evidence_grounded"),
                        ))

                if aspect_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO public.absa_aspect
                            (prediction_id, aspect_id, sentiment, evidence_text, evidence_grounded)
                        VALUES %s
                        ON CONFLICT DO NOTHING
                        """,
                        aspect_rows,
                    )
                    total_a += len(aspect_rows)

                conn.commit()
                print(f"  Đã nạp {min(start + db_batch, len(records))}/{len(records)} | +{total_p} predictions, +{total_a} aspects")

    print(f"Hoàn tất Upload lên Neon! Tổng cộng: +{total_p} absa_prediction, +{total_a} absa_aspect")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("export")

    p_inf = sub.add_parser("infer")
    p_inf.add_argument("--chunk-size", type=int, default=1000)
    p_inf.add_argument("--concurrency", type=int, default=8)

    p_up = sub.add_parser("upload")
    p_up.add_argument("--db-batch", type=int, default=1000)

    args = parser.parse_args()
    if args.cmd == "export":
        cmd_export()
    elif args.cmd == "infer":
        cmd_infer(args.chunk_size, args.concurrency)
    elif args.cmd == "upload":
        cmd_upload(args.db_batch)


if __name__ == "__main__":
    main()