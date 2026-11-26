"""Quản lý bảng prediction_set: xem, đăng ký, chuyển set đang active.

API và DE (sync_silver_to_public_gold.py) chỉ dùng set is_active, và API bỏ qua set có taxonomy khác
taxonomy hiện hành (docs/taxonomy_v2.json). Script này chặn đúng hai lỗi đó. Chạy trong thư mục backend/:

    python -m scripts.prediction_set list
    python -m scripts.prediction_set register --id qwen35_2b_prompt_v2 \\
        --model "Qwen/Qwen3.5-2B@<sha>" --prompt prompt_v1 --activate
    python -m scripts.prediction_set activate --id qwen35_2b_prompt_v2

Sau khi đổi set active, DE chạy lại Gold cho set đó:
    python data_engineer/src/sync_silver_to_public_gold.py --gold-only --prediction-set-id <id>
"""

import argparse
import logging
import sys

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from core.taxonomy import TAXONOMY_VERSION
from database import SessionLocal, engine
from models.absa_model import AbsaPrediction, PredictionSet
from models.mart_model import MartReviewWindow

logger = logging.getLogger("prediction_set")


def list_sets(db: Session) -> list[dict]:
    predictions = (
        select(AbsaPrediction.prediction_set_id, func.count().label("n"))
        .group_by(AbsaPrediction.prediction_set_id)
        .subquery()
    )
    gold = (
        select(MartReviewWindow.prediction_set_id, func.count().label("n"))
        .group_by(MartReviewWindow.prediction_set_id)
        .subquery()
    )
    rows = db.execute(
        select(
            PredictionSet,
            func.coalesce(predictions.c.n, 0),
            func.coalesce(gold.c.n, 0),
        )
        .outerjoin(predictions, predictions.c.prediction_set_id == PredictionSet.prediction_set_id)
        .outerjoin(gold, gold.c.prediction_set_id == PredictionSet.prediction_set_id)
        .order_by(PredictionSet.created_at)
    ).all()
    return [
        {
            "id": ps.prediction_set_id,
            "taxonomy": ps.taxonomy_version,
            "active": ps.is_active,
            "predictions": n_pred,
            "gold_rows": n_gold,
            "model": ps.model_name,
            "prompt": ps.prompt_version,
        }
        for ps, n_pred, n_gold in rows
    ]


def activate(db: Session, prediction_set_id: str) -> None:
    """Tắt set đang active rồi bật set mới trong cùng transaction (index chỉ cho phép một set active)."""
    target = db.get(PredictionSet, prediction_set_id)
    if target is None:
        raise ValueError(f"Không có prediction_set '{prediction_set_id}'. Đăng ký bằng lệnh register trước.")
    if target.taxonomy_version != TAXONOMY_VERSION:
        raise ValueError(
            f"'{prediction_set_id}' dùng {target.taxonomy_version}, API chỉ nhận {TAXONOMY_VERSION}: "
            "bật lên thì dashboard sẽ báo chưa có dữ liệu."
        )
    db.execute(update(PredictionSet).where(PredictionSet.is_active).values(is_active=False))
    db.flush()
    target.is_active = True


def register(db: Session, prediction_set_id: str, model: str, prompt: str, taxonomy: str) -> bool:
    """Thêm set mới; trả về False nếu set đã có với đúng các giá trị đó. Khác giá trị thì báo lỗi."""
    if taxonomy != TAXONOMY_VERSION:
        raise ValueError(f"taxonomy {taxonomy} khác taxonomy hiện hành {TAXONOMY_VERSION}; API sẽ bỏ qua set này.")
    existing = db.get(PredictionSet, prediction_set_id)
    if existing is not None:
        same = (existing.model_name, existing.prompt_version, existing.taxonomy_version) == (model, prompt, taxonomy)
        if not same:
            raise ValueError(
                f"'{prediction_set_id}' đã có với model/prompt/taxonomy khác. "
                "Đổi bất kỳ thành phần nào thì phải đổi id (quy ước của R3)."
            )
        return False
    db.add(
        PredictionSet(
            prediction_set_id=prediction_set_id,
            model_name=model,
            prompt_version=prompt,
            taxonomy_version=taxonomy,
            is_active=False,
        )
    )
    db.flush()
    return True


def _print_sets(db: Session) -> None:
    sets = list_sets(db)
    if not sets:
        print("Bảng prediction_set đang trống.")
        return
    for s in sets:
        mark = "*" if s["active"] else " "
        print(
            f"{mark} {s['id']:<28} {s['taxonomy']:<16} predictions={s['predictions']:<7} "
            f"gold_rows={s['gold_rows']:<5} {s['model']} / {s['prompt']}"
        )
    print("(* = đang active)")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="liệt kê các set, số dự đoán và số dòng Gold của từng set")
    reg = sub.add_parser("register", help="đăng ký set mới (taxonomy phải là taxonomy hiện hành)")
    reg.add_argument("--id", required=True)
    reg.add_argument("--model", required=True, help="vd. Qwen/Qwen3.5-2B@<sha40>")
    reg.add_argument("--prompt", required=True, help="vd. prompt_v1")
    reg.add_argument("--taxonomy", default=TAXONOMY_VERSION)
    reg.add_argument("--activate", action="store_true", help="bật luôn set này (tắt set đang active)")
    act = sub.add_parser("activate", help="chuyển set đang active sang set khác")
    act.add_argument("--id", required=True)
    args = parser.parse_args()

    logger.info("DB: %s", engine.url.host)
    with SessionLocal() as db:
        try:
            if args.command == "register":
                created = register(db, args.id, args.model, args.prompt, args.taxonomy)
                logger.info("Đã đăng ký %s" if created else "%s đã có sẵn, giữ nguyên", args.id)
                if args.activate:
                    activate(db, args.id)
                    logger.info("Đã bật %s", args.id)
            elif args.command == "activate":
                activate(db, args.id)
                logger.info("Đã bật %s", args.id)
        except ValueError as exc:
            db.rollback()
            logger.error("%s", exc)
            return 1
        db.commit()
        _print_sets(db)
    return 0


if __name__ == "__main__":
    sys.exit(main())
