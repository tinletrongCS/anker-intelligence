"""Backfill ABSA offline: Silver (Neon) -> AI (E1) -> public.absa_prediction / absa_aspect (Neon).

    python run_bulk_offline.py export                 # Silver có text NLP (kể cả chỉ có tiêu đề) -> requests JSONL (mặc định: TẤT CẢ, chạy lại từ đầu)
    python run_bulk_offline.py export --only-missing  # chỉ review chưa có kết quả ok
    python run_bulk_offline.py bundle                 # zip để chạy infer trên Colab (scripts/backfill_colab.ipynb)
    python run_bulk_offline.py infer --llm-target colab --launch   # trên Colab: tự bật vLLM, 64 request song song
    python run_bulk_offline.py infer --llm-target local            # máy có GPU đang chạy share_llm (cần ABSA_LLM_API_KEY)
    python run_bulk_offline.py upload                 # kết quả -> Neon (ghi đè kết quả cũ khi export là chạy lại toàn bộ)
    python run_bulk_offline.py upload --prune         # như trên + xoá kết quả cũ của prediction_set mà lần này không ghi tới

- Request dựng bằng ingestion common_config.build_absa_request (cùng hàm DI dùng cho Kafka; text gốc, AI core tự xử lý dấu ").
- infer chạy pipeline.run_worker --mode jsonl: có tqdm, resume theo commits.log nếu bị ngắt (chạy lại đúng lệnh).
- upload dùng chung sink với Kafka (ingestion absa_results_consumer.flush_absa): map (review_key, content_hash)
  -> review_revision, upsert absa_prediction + absa_aspect; chạy lại nhiều lần an toàn.
- DATABASE_URL (Neon) chỉ cần cho export / upload; infer trên Colab không cần DB.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tomllib
import zipfile
from datetime import UTC, datetime
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent
AI_MODEL_DIR = ROOT_DIR / "ai_model"
INGESTION_SRC = ROOT_DIR / "ingestion" / "src"
OFFLINE_DIR = AI_MODEL_DIR / "tmp_offline"
PENDING_FILE = OFFLINE_DIR / "pending_reviews.jsonl"
EXPORT_META = OFFLINE_DIR / "export_meta.json"
WORKER_OUT = OFFLINE_DIR / "worker_out"  # results.jsonl, dlq.jsonl, commits.log (resume)
BUNDLE_ZIP = OFFLINE_DIR / "absa_backfill_bundle.zip"
BUNDLE_PART_MB = 15  # extension Colab (VS Code) upload cả file trong 1 request: file ~87 MB bị 400 Bad Request
# Code + adapter cần cho infer trên Colab (base model tải từ HF bằng scripts.download_weights)
BUNDLE_DIRS = ("ai_model/src", "ai_model/pipeline", "ai_model/conf")
BUNDLE_FILES = (
    "run_bulk_offline.py", "ai_model/requirements.txt", "ai_model/scripts/__init__.py",
    "ai_model/scripts/serve_vllm.sh", "ai_model/scripts/download_weights.py",
)  # fmt: skip


def prediction_set_id() -> str:
    conf = tomllib.loads((AI_MODEL_DIR / "conf" / "runtime.toml").read_text(encoding="utf-8"))
    return conf["prediction_set"]["id"]


def neon_dsn() -> str:
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        sys.exit("Thiếu biến môi trường DATABASE_URL (Neon)")
    return dsn


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def cmd_export(only_missing: bool) -> None:
    import psycopg2
    from tqdm import tqdm

    sys.path.insert(0, str(INGESTION_SRC))
    from common_config import build_absa_request  # cùng hàm DI dùng cho absa.requests.*

    ps_id = prediction_set_id()
    sql = """
        SELECT s.review_key, s.content_hash, s.category_id, s.full_text_for_nlp, s.review_text_clean,
               s.has_text, s.event_id, s.ingest_mode
        FROM public.silver_reviews_clean s
        WHERE COALESCE(NULLIF(TRIM(s.full_text_for_nlp), ''), NULLIF(TRIM(s.review_text_clean), '')) IS NOT NULL
    """
    if only_missing:
        sql += """
          AND NOT EXISTS (
              SELECT 1 FROM public.review r
              JOIN public.review_revision rr ON rr.review_id = r.review_id AND rr.content_hash = s.content_hash
              JOIN public.absa_prediction p ON p.revision_id = rr.revision_id
              WHERE r.review_key = s.review_key AND p.prediction_set_id = %s AND p.status = 'ok')
        """
    sql += " ORDER BY s.review_key"
    OFFLINE_DIR.mkdir(parents=True, exist_ok=True)
    if WORKER_OUT.exists():  # commits.log trỏ theo số dòng của file cũ -> lưu lại, không resume nhầm
        archived = WORKER_OUT.with_name(f"worker_out_{datetime.now(UTC):%Y%m%dT%H%M%SZ}")
        WORKER_OUT.rename(archived)
        print(f"Đã chuyển kết quả của lần export trước sang {archived}")

    n = 0
    with psycopg2.connect(neon_dsn()) as conn, conn.cursor(name="silver_export") as cur:
        cur.itersize = 5000
        cur.execute(sql, (ps_id,) if only_missing else None)
        cols = [d[0] for d in cur.description] if cur.description else None
        with PENDING_FILE.open("w", encoding="utf-8") as fh:
            for row in tqdm(cur, desc="Export Silver", unit="review", dynamic_ncols=True):
                cols = cols or [d[0] for d in cur.description]
                req = build_absa_request(dict(zip(cols, row, strict=True)))
                if req is not None:
                    fh.write(json.dumps(req, ensure_ascii=False) + "\n")
                    n += 1
    meta = {"exported_at": datetime.now(UTC).isoformat(timespec="seconds"), "requests": n,
            "only_missing": only_missing, "prediction_set_id": ps_id, "sha256": sha256_file(PENDING_FILE)}  # fmt: skip
    EXPORT_META.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    print(f"Xong: {n} request -> {PENDING_FILE} ({'chỉ review thiếu' if only_missing else 'chạy lại toàn bộ'})")


def cmd_bundle(part_mb: int) -> None:
    if not PENDING_FILE.exists():
        sys.exit("Chưa có pending_reviews.jsonl: chạy 'export' trước.")
    sys.path.insert(0, str(AI_MODEL_DIR))
    from src.settings import load_settings

    adapter = load_settings().serve.lora_adapter
    if adapter is None or not adapter.exists():
        sys.exit("conf/runtime.toml [serve].lora_adapter chưa có trên máy (weights/absa_sft_v1)")
    files = [ROOT_DIR / f for f in BUNDLE_FILES]
    for d in BUNDLE_DIRS:
        files += [p for p in (ROOT_DIR / d).rglob("*") if p.is_file() and "__pycache__" not in p.parts]
    files += [p for p in adapter.iterdir() if p.is_file()]
    files += [PENDING_FILE, EXPORT_META]
    with zipfile.ZipFile(BUNDLE_ZIP, "w", zipfile.ZIP_DEFLATED) as zf:
        for f in sorted(set(files)):
            zf.write(f, f.relative_to(ROOT_DIR).as_posix())
    for old in OFFLINE_DIR.glob(f"{BUNDLE_ZIP.name}.part*"):
        old.unlink()
    data, size = BUNDLE_ZIP.read_bytes(), part_mb * 2**20
    parts = [BUNDLE_ZIP.with_name(f"{BUNDLE_ZIP.name}.part{i // size + 1:03d}") for i in range(0, len(data), size)]
    for i, part in enumerate(parts):
        part.write_bytes(data[i * size : (i + 1) * size])
    digest = BUNDLE_ZIP.with_name(f"{BUNDLE_ZIP.name}.sha256")
    digest.write_text(f"{hashlib.sha256(data).hexdigest()}  {BUNDLE_ZIP.name}  parts={len(parts)}\n", encoding="utf-8")
    print(f"Bundle: {BUNDLE_ZIP} ({len(data) / 2**20:.0f} MB, {len(set(files))} file)")
    print(f"Upload lên Colab /content (hoặc Google Drive MyDrive/absa_backfill/): {digest.name} + {len(parts)} phần "
          f"{parts[0].name} .. {parts[-1].name} (mỗi phần <= {part_mb} MB), rồi chạy ai_model/scripts/backfill_colab.ipynb")


def cmd_infer(llm_target: str, concurrency: int | None, launch: bool) -> int:
    if not PENDING_FILE.exists():
        sys.exit(f"Chưa có {PENDING_FILE}: chạy 'export' trước.")
    cmd = [
        sys.executable, "-m", "pipeline.run_worker", "--mode", "jsonl", "--backend", "vllm",
        "--llm-target", llm_target, "--input-jsonl", str(PENDING_FILE), "--out-dir", str(WORKER_OUT),
    ]  # fmt: skip
    if concurrency:
        cmd += ["--concurrency", str(concurrency)]
    if launch:
        cmd.append("--launch")
    done = sum(1 for _ in (WORKER_OUT / "commits.log").open()) if (WORKER_OUT / "commits.log").exists() else 0
    print(f"Infer: {PENDING_FILE.name} | đã xong trước đó: {done} | target={llm_target} | out={WORKER_OUT}")
    rc = subprocess.run(cmd, cwd=str(AI_MODEL_DIR), check=False).returncode
    if rc != 0:
        print("Worker dừng giữa chừng (lỗi tạm thời / Ctrl+C). Chạy lại đúng lệnh này để tiếp tục từ chỗ dừng.")
    return rc


PRUNE_SQL = """
DELETE FROM public.absa_prediction
WHERE prediction_set_id = ANY(%s) AND stored_at < %s
"""  # absa_aspect đi theo (ON DELETE CASCADE)


def prune_stale(conn, sets: list[str], upload_started) -> int:
    """Xoá kết quả của các prediction_set mà lần upload này không ghi tới (stored_at cũ hơn lúc bắt đầu upload).

    Gồm: review không còn trong file (data/model cũ) và kết quả ok cũ mà kết quả lỗi mới không được phép ghi đè.
    """
    with conn.cursor() as cur:
        cur.execute(PRUNE_SQL, (sets, upload_started))
        deleted = cur.rowcount
    conn.commit()
    return deleted


def cmd_upload(results: Path, db_batch: int, overwrite_ok: bool | None, prune: bool = False) -> None:
    import psycopg2
    from tqdm import tqdm

    sys.path.insert(0, str(INGESTION_SRC))
    from absa_results_consumer import (  # cùng sink với luồng Kafka
        flush_absa,
        parse_absa_result,
    )

    if not results.exists():
        sys.exit(f"Không thấy {results}")
    if prune and (not EXPORT_META.exists() or json.loads(EXPORT_META.read_text())["only_missing"]):
        sys.exit("--prune chỉ dùng khi export là chạy lại toàn bộ (không --only-missing): nếu không sẽ xoá kết quả còn đúng.")
    if overwrite_ok is None:  # mặc định theo lần export: chạy lại toàn bộ -> kết quả mới thay kết quả cũ
        overwrite_ok = not json.loads(EXPORT_META.read_text())["only_missing"] if EXPORT_META.exists() else False
    if prune and not overwrite_ok:
        sys.exit("--prune cần ghi đè kết quả ok (không dùng cùng --keep-ok): nếu không sẽ xoá kết quả ok không được ghi lại.")
    rows, bad = [], 0
    for line in results.open(encoding="utf-8"):
        if line.strip():
            parsed = parse_absa_result(line.encode("utf-8"))
            if parsed is None:
                bad += 1
            else:
                rows.append(parsed)
    totals = {"received": 0, "matched": 0, "written": 0, "aspects": 0}
    with psycopg2.connect(neon_dsn()) as conn:
        with conn.cursor() as cur:  # giờ DB (cùng đồng hồ với stored_at = now() trong sink)
            cur.execute("SELECT clock_timestamp()")
            upload_started = cur.fetchone()[0]
        conn.commit()
        bar = tqdm(total=len(rows), desc="Upload Neon", unit="review", dynamic_ncols=True)
        for start in range(0, len(rows), db_batch):
            st = flush_absa(conn, rows[start : start + db_batch], overwrite_ok=overwrite_ok)
            for k in totals:
                totals[k] += st[k]
            bar.update(len(rows[start : start + db_batch]))
            bar.set_postfix(written=totals["written"], unmatched=totals["received"] - totals["matched"])
        bar.close()
        sets = sorted({r["prediction_set_id"] for r in rows})
        totals["pruned"] = prune_stale(conn, sets, upload_started) if prune and rows else 0
    print(json.dumps({"results": len(rows), "invalid_lines": bad, "overwrite_ok": overwrite_ok, **totals,
                      "unmatched_no_revision": totals["received"] - totals["matched"]}, indent=2))  # fmt: skip
    if totals["received"] > totals["matched"]:
        print("Có kết quả chưa có review_revision trên Neon: chạy R2 sync rồi 'upload' lại (an toàn, không nhân bản).")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_exp = sub.add_parser("export")
    p_exp.add_argument("--only-missing", action="store_true", help="Chỉ review chưa có kết quả ok (mặc định: tất cả)")
    p_bun = sub.add_parser("bundle")
    p_bun.add_argument("--part-mb", type=int, default=BUNDLE_PART_MB, help="Cắt zip thành các phần <= N MB để upload")
    p_inf = sub.add_parser("infer")
    p_inf.add_argument("--llm-target", default="local", help="local | server | colab (ai_model/conf/llm_targets.yaml)")
    p_inf.add_argument("--concurrency", type=int, default=None, help="Mặc định: concurrency tối đa của target")
    p_inf.add_argument("--launch", action="store_true", help="Tự bật vLLM trên máy này (Colab: luôn dùng)")
    p_up = sub.add_parser("upload")
    p_up.add_argument("--results", type=Path, default=WORKER_OUT / "results.jsonl")
    p_up.add_argument("--db-batch", type=int, default=500)
    g = p_up.add_mutually_exclusive_group()
    g.add_argument("--overwrite-ok", dest="overwrite_ok", action="store_true", default=None)
    g.add_argument("--keep-ok", dest="overwrite_ok", action="store_false")
    p_up.add_argument("--prune", action="store_true",
                      help="Sau upload: xoá kết quả cũ của prediction_set không có trong file (chỉ khi export toàn bộ)")
    args = parser.parse_args()
    if args.cmd == "export":
        cmd_export(args.only_missing)
    elif args.cmd == "bundle":
        cmd_bundle(args.part_mb)
    elif args.cmd == "infer":
        return cmd_infer(args.llm_target, args.concurrency, args.launch)
    elif args.cmd == "upload":
        cmd_upload(args.results, args.db_batch, args.overwrite_ok, args.prune)
    return 0


if __name__ == "__main__":
    sys.exit(main())
