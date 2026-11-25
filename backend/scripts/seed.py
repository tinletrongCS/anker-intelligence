"""Nạp dữ liệu MINH HỌA (không phải dữ liệu thật) để dev API và giao diện trước khi có dữ liệu từ R1–R3.

Chạy trong thư mục backend/, sau khi đã chạy scripts.init_db:

    python -m scripts.seed           # nạp lại dữ liệu minh họa; từ chối nếu DB đã có dữ liệu của R1–R3
    python -m scripts.seed --clear   # chỉ xóa dữ liệu minh họa, giữ nguyên dữ liệu thật (dùng cho DB chung)
    python -m scripts.seed --force   # XÓA TOÀN BỘ dữ liệu rồi nạp lại; chỉ cho DB trên máy local
"""

import argparse
import logging
import sys

from database import SessionLocal, engine
from scripts.fixtures.seed_data import clear_business_data, clear_seed_data, count_non_seed_rows, seed_database
from scripts.init_db import is_local_database

logger = logging.getLogger("seed")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--clear", action="store_true", help="chỉ xóa dữ liệu minh họa, không nạp lại")
    mode.add_argument("--force", action="store_true", help="xóa toàn bộ dữ liệu nghiệp vụ rồi nạp lại (chỉ DB local)")
    args = parser.parse_args()

    if args.force and not is_local_database(engine):
        logger.error(
            "Từ chối --force trên DB không phải local (%s). Dùng --clear để xóa dữ liệu minh họa.", engine.url.host
        )
        return 1

    with SessionLocal() as db:
        if args.clear:
            removed = clear_seed_data(db)
            db.commit()
            logger.info("Đã xóa dữ liệu minh họa: %s", removed)
            return 0

        others = count_non_seed_rows(db)
        if others and not args.force:
            logger.error("DB đang có dữ liệu không phải seed %s. Không nạp dữ liệu minh họa vào DB này.", others)
            return 1

        clear_business_data(db)
        summary = seed_database(db)
        db.commit()

    logger.info("Seed xong: %s", summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
