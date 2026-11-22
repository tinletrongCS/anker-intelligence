"""Nạp dữ liệu MINH HỌA (không phải dữ liệu thật) để dev API và giao diện trước khi có dữ liệu từ R1–R3.

Chạy trong thư mục backend/, sau khi đã chạy scripts.init_db:

    python -m scripts.seed           # chỉ chạy khi DB chưa có review thật
    python -m scripts.seed --force   # XÓA dữ liệu nghiệp vụ hiện có rồi seed lại
"""

import argparse
import logging
import sys

from sqlalchemy import func, select

from database import SessionLocal
from models import Review
from scripts.fixtures.seed_data import SEED_KEY_PREFIX, clear_business_data, seed_database

logger = logging.getLogger("seed")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--force", action="store_true", help="cho phép xóa dữ liệu không phải seed")
    args = parser.parse_args()

    with SessionLocal() as db:
        real_reviews = db.scalar(
            select(func.count(Review.review_id)).where(Review.review_key.not_like(f"{SEED_KEY_PREFIX}%"))
        )
        if real_reviews and not args.force:
            logger.error("DB đang có %s review không phải seed. Dùng --force nếu thật sự muốn xóa.", real_reviews)
            return 1

        clear_business_data(db)
        summary = seed_database(db)
        db.commit()

    logger.info("Seed xong: %s", summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
