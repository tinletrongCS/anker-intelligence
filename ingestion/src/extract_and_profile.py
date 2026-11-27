#!/usr/bin/env python3
"""
Data Extraction (Streaming) & Initial Profiling Pipeline
========================================================
Đồ án Big Data Analytics:
    "Hệ thống phân tích phản hồi khách hàng và cảnh báo sớm vấn đề chất lượng sản phẩm"

Nguồn dữ liệu:
    Hugging Face Hub - McAuley-Lab/Amazon-Reviews-2023
    - Metadata: raw_meta_Cell_Phones_and_Accessories
    - Reviews : raw_review_Cell_Phones_and_Accessories

Kiến trúc xử lý:
    - Giai đoạn 1: Stream & lọc Metadata sản phẩm theo 5 thương hiệu công nghệ mục tiêu
      (UGREEN, Anker, Baseus, Logitech, SoundPEATS) và 5 nhóm ngành hàng chính.
      Output: <output-dir>/data/raw/filtered_products_meta.jsonl
    - Giai đoạn 2: Stream & lọc Reviews tương ứng theo tập `parent_asin` đã lọc,
      giữ nguyên bản dữ liệu raw (phục vụ Profiling & Cleaning) kèm `extracted_at`.
      Output: <output-dir>/data/raw/raw_reviews_sample.jsonl
    - Giai đoạn 3: Đọc lại dữ liệu đã lưu theo kiểu streaming để tính toán và xuất
      Initial Profiling Report ra console, JSON và Markdown.
      Output: <reports-dir>/initial_data_profiling.json & .md

Lệnh chạy mẫu:
    1) Cài đặt thư viện:
        pip install -r requirements.txt

    2) Chạy đầy đủ theo cấu hình chuẩn đồ án (mục tiêu 200.000 reviews, tối đa 8.000 sản phẩm):
        python src/extract_and_profile.py ^
            --target-reviews 200000 ^
            --max-products 8000 ^
            --output-dir .

    3) Chạy thử nghiệm nhanh (smoke test) để kiểm tra pipeline trong ~1-2 phút:
        python src/extract_and_profile.py ^
            --target-reviews 2000 ^
            --max-products 500 ^
            --max-scan-meta 50000 ^
            --max-scan-reviews 100000 ^
            --output-dir .

    4) Bỏ qua Giai đoạn 1 nếu đã có sẵn `filtered_products_meta.jsonl` và chỉ chạy lại Giai đoạn 2 + 3:
        python src/extract_and_profile.py ^
            --skip-meta-extraction ^
            --target-reviews 200000 ^
            --output-dir .
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Pattern, Sequence, Set, Tuple

from datasets import load_dataset
from huggingface_hub import HfFileSystem
from tqdm import tqdm

# =============================================================================
# CONSTANTS & DOMAIN CONFIGURATION
# =============================================================================

DATASET_REPO = "McAuley-Lab/Amazon-Reviews-2023"
META_CONFIG = "raw_meta_Cell_Phones_and_Accessories"
REVIEW_CONFIG = "raw_review_Cell_Phones_and_Accessories"

# Fallback trực tiếp sang file JSONL trên Hugging Face Hub trong trường hợp
# phiên bản `datasets` (>= 4.0) không còn hỗ trợ dataset loading script.
FALLBACK_META_URI = (
    "hf://datasets/McAuley-Lab/Amazon-Reviews-2023/"
    "raw/meta_categories/meta_Cell_Phones_and_Accessories.jsonl"
)
FALLBACK_REVIEW_URI = (
    "hf://datasets/McAuley-Lab/Amazon-Reviews-2023/"
    "raw/review_categories/Cell_Phones_and_Accessories.jsonl"
)

TARGET_BRANDS: Tuple[str, ...] = (
    "UGREEN",
    "Anker",
    "Baseus",
    "Logitech",
    "SoundPEATS",
)

# Dùng word-boundary (\b) để tránh khớp nhầm chuỗi con (vd: "banker" khớp "anker").
BRAND_PATTERNS: List[Tuple[str, Pattern[str]]] = [
    (brand, re.compile(rf"\b{re.escape(brand)}\b", re.IGNORECASE))
    for brand in TARGET_BRANDS
]

# Thứ tự ưu tiên phân loại ngành hàng (ưu tiên cụm từ đặc trưng trước cụm từ chung
# để tránh nhầm lẫn như "Portable Charger" bị xếp vào "Củ sạc nhanh" thay vì "Pin sạc dự phòng",
# hoặc "USB-C Hub" bị xếp vào "Cáp sạc").
CATEGORY_RULES: List[Tuple[str, Pattern[str]]] = [
    (
        "Pin sạc dự phòng (Power Bank)",
        re.compile(r"\b(power\s*bank|portable\s*charger)\b", re.IGNORECASE),
    ),
    (
        "Hub chuyển đổi & Dock (USB-C Hub & Dock)",
        re.compile(
            r"\b(usb-?c\s*hub|docking\s*station|\bhub\b|\bdock\b|ethernet\s*adapter|hdmi\s*adapter)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "Tai nghe không dây (Wireless Audio)",
        re.compile(
            r"\b(earbuds?|headphones?|earphones?|headset|true\s*wireless|bluetooth\s*(earbuds?|headphones?|audio))\b",
            re.IGNORECASE,
        ),
    ),
    (
        "Củ sạc nhanh (Fast Charger)",
        re.compile(
            r"\b(wall\s*charger|power\s*adapter|gan\b|fast\s*charger|charging\s*block|ac\s*adapter|charger)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "Cáp sạc & truyền dữ liệu (Charging & Data Cable)",
        re.compile(
            r"\b(cables?|usb-?c|lightning|cords?)\b",
            re.IGNORECASE,
        ),
    ),
    # Nhánh phụ cho các từ khóa rộng hơn (Adapter / Wireless / Bluetooth) khi chưa khớp ở trên
    (
        "Hub chuyển đổi & Dock (USB-C Hub & Dock)",
        re.compile(r"\badapter\b", re.IGNORECASE),
    ),
    (
        "Tai nghe không dây (Wireless Audio)",
        re.compile(r"\b(wireless|bluetooth)\b", re.IGNORECASE),
    ),
]

META_REQUIRED_FIELDS: Tuple[str, ...] = (
    "parent_asin",
    "title",
    "store",
    "categories",
    "price",
    "average_rating",
    "rating_number",
)

REVIEW_REQUIRED_FIELDS: Tuple[str, ...] = (
    "rating",
    "title",
    "text",
    "images",
    "asin",
    "parent_asin",
    "user_id",
    "timestamp",
    "helpful_vote",
    "verified_purchase",
)


# =============================================================================
# LOGGING & CLI ARGUMENT PARSING
# =============================================================================


def setup_logging(log_level: str = "INFO", log_file: Optional[Path] = None) -> logging.Logger:
    """Cấu hình logger chuẩn cho pipeline (console + tùy chọn ghi file log)."""
    logger = logging.getLogger("amazon_reviews_extraction")
    logger.setLevel(getattr(logging, log_level.upper(), logging.INFO))
    logger.handlers.clear()

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    """Phân tích tham số dòng lệnh cho pipeline."""
    parser = argparse.ArgumentParser(
        description=(
            "Data Extraction (Streaming) & Initial Profiling cho dataset "
            "McAuley-Lab/Amazon-Reviews-2023 (Cell_Phones_and_Accessories)."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--target-reviews",
        type=int,
        default=200_000,
        help="Số lượng reviews mục tiêu cần thu thập ở Giai đoạn 2.",
    )
    parser.add_argument(
        "--max-products",
        type=int,
        default=8_000,
        help="Giới hạn tối đa số sản phẩm mục tiêu (khuyến nghị 5.000 - 10.000) ở Giai đoạn 1.",
    )
    parser.add_argument(
        "--max-scan-meta",
        type=int,
        default=None,
        help="Giới hạn tối đa số bản ghi metadata quét qua (None = quét đến khi đủ max-products hoặc hết tập).",
    )
    parser.add_argument(
        "--max-scan-reviews",
        type=int,
        default=None,
        help="Giới hạn tối đa số bản ghi review quét qua (None = quét đến khi đủ target-reviews hoặc hết tập).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("."),
        help="Thư mục gốc dự án để lưu `data/raw/` và `reports/`.",
    )
    parser.add_argument(
        "--skip-meta-extraction",
        action="store_true",
        help="Bỏ qua Giai đoạn 1 và nạp danh sách parent_asin từ `data/raw/filtered_products_meta.jsonl` sẵn có.",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Mức độ chi tiết của log.",
    )
    args = parser.parse_args(argv)

    if args.target_reviews <= 0:
        parser.error("--target-reviews phải là số nguyên dương.")
    if args.max_products <= 0:
        parser.error("--max-products phải là số nguyên dương.")
    if args.max_scan_meta is not None and args.max_scan_meta <= 0:
        parser.error("--max-scan-meta phải là số nguyên dương.")
    if args.max_scan_reviews is not None and args.max_scan_reviews <= 0:
        parser.error("--max-scan-reviews phải là số nguyên dương.")

    return args


# =============================================================================
# STREAMING LOADER & FILTERING HELPERS
# =============================================================================


def _stream_jsonl_from_hf_hub(
    hf_uri: str,
    logger: logging.Logger,
) -> Iterator[Dict[str, Any]]:
    """
    Stream từng dòng file JSONL trực tiếp từ Hugging Face Hub qua `HfFileSystem`
    (không tải toàn bộ file về ổ cứng, không bị lỗi ép kiểu schema PyArrow).
    """
    hf_path = hf_uri.removeprefix("hf://")
    logger.info("Đang stream JSONL trực tiếp từ Hugging Face Hub: %s", hf_path)
    fs = HfFileSystem()
    with fs.open(hf_path, mode="r", encoding="utf-8") as remote_file:
        for line_num, line in enumerate(remote_file, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as exc:
                logger.debug("Bỏ qua dòng JSON lỗi #%d từ %s: %s", line_num, hf_path, exc)


def load_streaming_dataset(
    config_name: str,
    fallback_uri: str,
    logger: logging.Logger,
) -> Iterable[Dict[str, Any]]:
    """
    Khởi tạo luồng streaming từ Hugging Face Datasets.

    Thử nạp bằng cấu hình chuẩn của `McAuley-Lab/Amazon-Reviews-2023` (`streaming=True`)
    và đọc thử bản ghi đầu tiên để phát hiện sớm lỗi ép kiểu PyArrow
    (`ArrowNotImplementedError` trên trường `images`/`videos` của dataset này) hoặc
    lỗi phiên bản `datasets` mới không hỗ trợ loading script. Khi gặp lỗi, tự động
    chuyển sang stream từng dòng JSONL trực tiếp từ Hugging Face Hub qua `HfFileSystem`.
    """
    logger.info("Đang mở kết nối streaming tới %s [%s]...", DATASET_REPO, config_name)
    try:
        ds = load_dataset(
            DATASET_REPO,
            config_name,
            split="full",
            streaming=True,
            trust_remote_code=True,
        )
        ds_iter = iter(ds)
        first_record = next(ds_iter, None)

        def _chain_first() -> Iterator[Dict[str, Any]]:
            if first_record is not None:
                yield first_record
            yield from ds_iter

        return _chain_first()
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Lỗi khi stream qua `datasets` script (%s: %s). "
            "Tự động chuyển sang chế độ fallback stream JSONL trực tiếp từ Hugging Face Hub.",
            type(exc).__name__,
            exc,
        )
        return _stream_jsonl_from_hf_hub(fallback_uri, logger)


def match_target_brand(store: Any, title: Any) -> Optional[str]:
    """
    Kiểm tra sản phẩm có thuộc 1 trong 5 thương hiệu mục tiêu hay không.
    Ưu tiên khớp trên trường `store` trước, sau đó kiểm tra trên `title`.
    Trả về tên thương hiệu chuẩn hóa hoặc None nếu không khớp.
    """
    store_text = str(store).strip() if store is not None else ""
    title_text = str(title).strip() if title is not None else ""

    for canonical_brand, pattern in BRAND_PATTERNS:
        if store_text and pattern.search(store_text):
            return canonical_brand

    for canonical_brand, pattern in BRAND_PATTERNS:
        if title_text and pattern.search(title_text):
            return canonical_brand

    return None


def classify_product_category(categories: Any, title: Any) -> Optional[str]:
    """
    Phân loại sản phẩm vào 1 trong 5 nhóm ngành hàng chính dựa trên `categories` và `title`.
    Trả về tên nhóm ngành hàng nếu khớp, ngược lại trả về None.
    """
    parts: List[str] = []
    if isinstance(title, str) and title.strip():
        parts.append(title)
    if isinstance(categories, list):
        parts.extend(str(item) for item in categories if item is not None)
    elif isinstance(categories, str) and categories.strip():
        parts.append(categories)

    combined_text = " | ".join(parts)
    if not combined_text:
        return None

    for category_name, pattern in CATEGORY_RULES:
        if pattern.search(combined_text):
            return category_name

    return None


# =============================================================================
# STAGE 1: STREAM & FILTER PRODUCT METADATA
# =============================================================================


def extract_filtered_metadata(
    meta_output_path: Path,
    max_products: int,
    max_scan_meta: Optional[int],
    logger: logging.Logger,
) -> Dict[str, Dict[str, str]]:
    """
    Giai đoạn 1: Stream & lọc Metadata sản phẩm mục tiêu.

    Lưu kết quả ra `filtered_products_meta.jsonl` và trả về bảng tra cứu
    `parent_asin -> {"brand": ..., "store": ..., "category": ...}` để phục vụ Giai đoạn 2 & 3.
    """
    meta_output_path.parent.mkdir(parents=True, exist_ok=True)
    stream = load_streaming_dataset(META_CONFIG, FALLBACK_META_URI, logger)

    product_index: Dict[str, Dict[str, str]] = {}
    scanned_count = 0
    matched_count = 0
    error_count = 0
    start_time = time.perf_counter()

    logger.info(
        "Bắt đầu Giai đoạn 1: Lọc metadata (max_products=%d, max_scan_meta=%s)",
        max_products,
        max_scan_meta,
    )

    with meta_output_path.open("w", encoding="utf-8") as fout:
        pbar = tqdm(
            desc="Stage 1 | Scanning Metadata",
            unit=" rec",
            total=max_scan_meta,
            dynamic_ncols=True,
        )
        try:
            for record in stream:
                scanned_count += 1
                pbar.update(1)

                try:
                    parent_asin = record.get("parent_asin")
                    if not parent_asin or not isinstance(parent_asin, str):
                        continue

                    # Tránh lưu trùng cùng một parent_asin trong tập metadata mục tiêu
                    if parent_asin in product_index:
                        continue

                    brand = match_target_brand(record.get("store"), record.get("title"))
                    if brand is None:
                        continue

                    category = classify_product_category(
                        record.get("categories"),
                        record.get("title"),
                    )
                    if category is None:
                        continue

                    extracted_record: Dict[str, Any] = {
                        field: record.get(field) for field in META_REQUIRED_FIELDS
                    }
                    # Thêm metadata kỹ thuật giúp dễ dàng phân nhóm ở bước Profiling & Analytics
                    extracted_record["matched_brand"] = brand
                    extracted_record["product_category"] = category
                    extracted_record["extracted_at"] = datetime.now(timezone.utc).isoformat()

                    fout.write(json.dumps(extracted_record, ensure_ascii=False) + "\n")

                    product_index[parent_asin] = {
                        "brand": brand,
                        "store": str(record.get("store") or "UNKNOWN"),
                        "category": category,
                    }
                    matched_count += 1

                    if matched_count % 500 == 0:
                        fout.flush()
                        pbar.set_postfix(matched=matched_count, errors=error_count)

                    if matched_count >= max_products:
                        logger.info(
                            "Đã đạt giới hạn max_products=%d sau khi quét %d bản ghi metadata.",
                            max_products,
                            scanned_count,
                        )
                        break

                except Exception as rec_exc:  # noqa: BLE001
                    error_count += 1
                    logger.debug(
                        "Lỗi khi xử lý bản ghi metadata #%d: %s",
                        scanned_count,
                        rec_exc,
                    )

                if max_scan_meta is not None and scanned_count >= max_scan_meta:
                    logger.info(
                        "Đã đạt giới hạn quét max_scan_meta=%d (thu thập được %d sản phẩm).",
                        max_scan_meta,
                        matched_count,
                    )
                    break
        finally:
            pbar.set_postfix(matched=matched_count, errors=error_count)
            pbar.close()

    elapsed = time.perf_counter() - start_time
    logger.info(
        "Hoàn tất Giai đoạn 1 trong %.2fs | Đã quét: %d | Sản phẩm đạt chuẩn: %d | Lỗi bỏ qua: %d | File: %s",
        elapsed,
        scanned_count,
        matched_count,
        error_count,
        meta_output_path,
    )
    return product_index


def load_existing_metadata_index(
    meta_output_path: Path,
    logger: logging.Logger,
) -> Dict[str, Dict[str, str]]:
    """Nạp lại bảng tra cứu `parent_asin` từ file `filtered_products_meta.jsonl` đã có sẵn."""
    if not meta_output_path.exists():
        raise FileNotFoundError(
            f"Không tìm thấy file metadata để tái sử dụng: {meta_output_path}"
        )

    product_index: Dict[str, Dict[str, str]] = {}
    with meta_output_path.open("r", encoding="utf-8") as fin:
        for line_num, line in enumerate(fin, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
                parent_asin = rec.get("parent_asin")
                if not parent_asin:
                    continue
                brand = rec.get("matched_brand") or match_target_brand(
                    rec.get("store"), rec.get("title")
                ) or "UNKNOWN"
                category = rec.get("product_category") or classify_product_category(
                    rec.get("categories"), rec.get("title")
                ) or "UNKNOWN"
                product_index[parent_asin] = {
                    "brand": brand,
                    "store": str(rec.get("store") or "UNKNOWN"),
                    "category": category,
                }
            except json.JSONDecodeError as exc:
                logger.warning("Bỏ qua dòng JSON lỗi #%d trong %s: %s", line_num, meta_output_path, exc)

    logger.info("Đã nạp %d sản phẩm mục tiêu từ %s", len(product_index), meta_output_path)
    return product_index


# =============================================================================
# STAGE 2: STREAM & FILTER CORRESPONDING REVIEWS
# =============================================================================


def extract_raw_reviews(
    valid_parent_asins: Set[str],
    reviews_output_path: Path,
    target_reviews: int,
    max_scan_reviews: Optional[int],
    logger: logging.Logger,
) -> Dict[str, int]:
    """
    Giai đoạn 2: Stream & lọc Reviews tương ứng với danh sách `parent_asin`.

    Giữ nguyên toàn bộ trường dữ liệu gốc (kể cả thiếu text, trùng lặp, bất thường)
    và gắn thêm trường kỹ thuật `extracted_at` (UTC ISO timestamp).
    """
    if not valid_parent_asins:
        raise ValueError("Danh sách parent_asin rỗng. Không thể chạy Giai đoạn 2.")

    reviews_output_path.parent.mkdir(parents=True, exist_ok=True)
    stream = load_streaming_dataset(REVIEW_CONFIG, FALLBACK_REVIEW_URI, logger)

    scanned_count = 0
    collected_count = 0
    error_count = 0
    start_time = time.perf_counter()

    logger.info(
        "Bắt đầu Giai đoạn 2: Lọc reviews cho %d parent_asin (target_reviews=%d, max_scan_reviews=%s)",
        len(valid_parent_asins),
        target_reviews,
        max_scan_reviews,
    )

    with reviews_output_path.open("w", encoding="utf-8") as fout:
        pbar = tqdm(
            desc="Stage 2 | Collecting Reviews",
            unit=" rev",
            total=target_reviews,
            dynamic_ncols=True,
        )
        try:
            for record in stream:
                scanned_count += 1

                try:
                    parent_asin = record.get("parent_asin")
                    if parent_asin in valid_parent_asins:
                        raw_review: Dict[str, Any] = {
                            field: record.get(field) for field in REVIEW_REQUIRED_FIELDS
                        }
                        raw_review["extracted_at"] = datetime.now(timezone.utc).isoformat()

                        fout.write(json.dumps(raw_review, ensure_ascii=False) + "\n")
                        collected_count += 1
                        pbar.update(1)

                        if collected_count % 2_000 == 0:
                            fout.flush()
                            pbar.set_postfix(
                                scanned=f"{scanned_count:,}",
                                hit_rate=f"{(collected_count / scanned_count) * 100:.2f}%",
                                errors=error_count,
                            )

                        if collected_count >= target_reviews:
                            logger.info(
                                "Đã thu thập đủ mục tiêu %d reviews sau khi quét %d bản ghi.",
                                target_reviews,
                                scanned_count,
                            )
                            break
                    elif scanned_count % 50_000 == 0:
                        pbar.set_postfix(
                            scanned=f"{scanned_count:,}",
                            hit_rate=f"{(collected_count / scanned_count) * 100:.2f}%",
                            errors=error_count,
                        )
                except Exception as rec_exc:  # noqa: BLE001
                    error_count += 1
                    logger.debug(
                        "Lỗi khi xử lý bản ghi review #%d: %s",
                        scanned_count,
                        rec_exc,
                    )

                if max_scan_reviews is not None and scanned_count >= max_scan_reviews:
                    logger.info(
                        "Đã đạt giới hạn quét max_scan_reviews=%d (thu thập được %d reviews).",
                        max_scan_reviews,
                        collected_count,
                    )
                    break
        finally:
            hit_rate_str = (
                f"{(collected_count / scanned_count) * 100:.2f}%"
                if scanned_count > 0
                else "0.00%"
            )
            pbar.set_postfix(scanned=f"{scanned_count:,}", hit_rate=hit_rate_str, errors=error_count)
            pbar.close()

    elapsed = time.perf_counter() - start_time
    logger.info(
        "Hoàn tất Giai đoạn 2 trong %.2fs | Đã quét: %d | Reviews thu thập: %d | Lỗi bỏ qua: %d | File: %s",
        elapsed,
        scanned_count,
        collected_count,
        error_count,
        reviews_output_path,
    )
    return {
        "scanned_reviews": scanned_count,
        "collected_reviews": collected_count,
        "review_stream_errors": error_count,
    }


# =============================================================================
# STAGE 3: INITIAL DATA PROFILING REPORT
# =============================================================================


def _pct(part: int, total: int) -> float:
    """Tính tỷ lệ phần trăm làm tròn 2 chữ số thập phân."""
    if total <= 0:
        return 0.0
    return round((part / total) * 100.0, 2)


def _timestamp_to_utc_iso(ts: Optional[int]) -> Optional[str]:
    """
    Chuyển đổi timestamp (epoch milliseconds trong Amazon Reviews 2023)
    sang chuỗi UTC ISO-8601. Tự động hỗ trợ nếu giá trị là epoch seconds.
    """
    if ts is None:
        return None
    try:
        numeric_ts = float(ts)
        # Amazon Reviews 2023 dùng milliseconds (~1e12). Nếu > 1e11 thì chia 1000.
        seconds = numeric_ts / 1000.0 if abs(numeric_ts) > 1e11 else numeric_ts
        return datetime.fromtimestamp(seconds, tz=timezone.utc).isoformat()
    except (ValueError, OSError, OverflowError):
        return None


def _update_completeness_counters(
    record: Dict[str, Any],
    fields: Sequence[str],
    null_counts: Counter[str],
    empty_str_counts: Counter[str],
    empty_list_counts: Counter[str],
) -> None:
    """Cập nhật bộ đếm null / chuỗi rỗng / mảng rỗng cho từng trường dữ liệu."""
    for field in fields:
        val = record.get(field)
        if val is None:
            null_counts[field] += 1
        elif isinstance(val, str) and val.strip() == "":
            empty_str_counts[field] += 1
        elif isinstance(val, list) and len(val) == 0:
            empty_list_counts[field] += 1


def _build_completeness_summary(
    total_records: int,
    fields: Sequence[str],
    null_counts: Counter[str],
    empty_str_counts: Counter[str],
    empty_list_counts: Counter[str],
) -> Dict[str, Dict[str, Any]]:
    """Tổng hợp thống kê độ đầy đủ cho từng cột."""
    summary: Dict[str, Dict[str, Any]] = {}
    for field in fields:
        n_null = null_counts[field]
        n_empty_str = empty_str_counts[field]
        n_empty_list = empty_list_counts[field]
        n_total_missing = n_null + n_empty_str + n_empty_list
        summary[field] = {
            "null_count": n_null,
            "null_pct": _pct(n_null, total_records),
            "empty_str_count": n_empty_str,
            "empty_str_pct": _pct(n_empty_str, total_records),
            "empty_list_count": n_empty_list,
            "empty_list_pct": _pct(n_empty_list, total_records),
            "total_missing_or_empty_count": n_total_missing,
            "total_missing_or_empty_pct": _pct(n_total_missing, total_records),
            "completeness_pct": round(100.0 - _pct(n_total_missing, total_records), 2)
            if total_records > 0
            else 0.0,
        }
    return summary


def generate_profiling_report(
    meta_path: Path,
    reviews_path: Path,
    report_json_path: Path,
    report_md_path: Path,
    run_stats: Dict[str, Any],
    logger: logging.Logger,
) -> Dict[str, Any]:
    """
    Giai đoạn 3: Đọc lại dữ liệu đã lưu từ đĩa (streaming) để tính toán
    các chỉ số Initial Profiling và xuất ra JSON, Markdown và Console.
    """
    logger.info("Bắt đầu Giai đoạn 3: Tính toán Initial Data Profiling Report...")

    # --- 3.1 Profile Metadata ---
    meta_total = 0
    meta_products_by_brand: Counter[str] = Counter()
    meta_products_by_raw_store: Counter[str] = Counter()
    meta_products_by_category: Counter[str] = Counter()
    meta_nulls: Counter[str] = Counter()
    meta_empty_strs: Counter[str] = Counter()
    meta_empty_lists: Counter[str] = Counter()
    asin_lookup: Dict[str, Dict[str, str]] = {}

    if meta_path.exists():
        with meta_path.open("r", encoding="utf-8") as fmeta:
            for line in fmeta:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                meta_total += 1

                brand = rec.get("matched_brand") or match_target_brand(
                    rec.get("store"), rec.get("title")
                ) or "UNKNOWN"
                raw_store = str(rec.get("store") or "NULL_OR_EMPTY")
                category = rec.get("product_category") or classify_product_category(
                    rec.get("categories"), rec.get("title")
                ) or "UNKNOWN"

                meta_products_by_brand[brand] += 1
                meta_products_by_raw_store[raw_store] += 1
                meta_products_by_category[category] += 1

                parent_asin = rec.get("parent_asin")
                if parent_asin:
                    asin_lookup[parent_asin] = {
                        "brand": brand,
                        "store": raw_store,
                        "category": category,
                    }

                _update_completeness_counters(
                    rec,
                    META_REQUIRED_FIELDS,
                    meta_nulls,
                    meta_empty_strs,
                    meta_empty_lists,
                )

    # --- 3.2 Profile Reviews ---
    review_total = 0
    reviews_by_brand: Counter[str] = Counter()
    reviews_by_raw_store: Counter[str] = Counter()
    reviews_by_category: Counter[str] = Counter()
    rating_dist: Counter[str] = Counter()
    negative_count = 0  # 1 - 3 sao
    positive_count = 0  # 4 - 5 sao
    other_rating_count = 0

    review_nulls: Counter[str] = Counter()
    review_empty_strs: Counter[str] = Counter()
    review_empty_lists: Counter[str] = Counter()

    dup_key_counts: Counter[Tuple[Any, Any, Any]] = Counter()
    min_ts: Optional[int] = None
    max_ts: Optional[int] = None
    invalid_ts_count = 0

    review_profile_fields = (*REVIEW_REQUIRED_FIELDS, "extracted_at")

    if reviews_path.exists():
        with reviews_path.open("r", encoding="utf-8") as frev:
            for line in tqdm(frev, desc="Stage 3 | Profiling Reviews", unit=" rev", dynamic_ncols=True):
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                review_total += 1

                # Join với metadata để thống kê theo thương hiệu & ngành hàng
                p_asin = rec.get("parent_asin")
                meta_info = asin_lookup.get(p_asin, {})
                brand = meta_info.get("brand", "UNMAPPED")
                raw_store = meta_info.get("store", "UNMAPPED")
                category = meta_info.get("category", "UNMAPPED")

                reviews_by_brand[brand] += 1
                reviews_by_raw_store[raw_store] += 1
                reviews_by_category[category] += 1

                # Phân phối điểm đánh giá
                rating_val = rec.get("rating")
                if isinstance(rating_val, (int, float)) and 1.0 <= float(rating_val) <= 5.0:
                    star_bucket = int(round(float(rating_val)))
                    rating_dist[f"{star_bucket}_star"] += 1
                    if float(rating_val) <= 3.0:
                        negative_count += 1
                    else:
                        positive_count += 1
                else:
                    rating_dist["invalid_or_null"] += 1
                    other_rating_count += 1

                # Độ đầy đủ dữ liệu
                _update_completeness_counters(
                    rec,
                    review_profile_fields,
                    review_nulls,
                    review_empty_strs,
                    review_empty_lists,
                )

                # Kiểm tra trùng lặp theo khóa (user_id, asin, timestamp)
                dup_key = (rec.get("user_id"), rec.get("asin"), rec.get("timestamp"))
                dup_key_counts[dup_key] += 1

                # Khoảng thời gian
                ts_val = rec.get("timestamp")
                if isinstance(ts_val, (int, float)):
                    ts_int = int(ts_val)
                    if min_ts is None or ts_int < min_ts:
                        min_ts = ts_int
                    if max_ts is None or ts_int > max_ts:
                        max_ts = ts_int
                else:
                    invalid_ts_count += 1

    # Tính số bản ghi nghi ngờ trùng lặp
    duplicate_extra_rows = sum(cnt - 1 for cnt in dup_key_counts.values() if cnt > 1)
    duplicate_unique_keys = sum(1 for cnt in dup_key_counts.values() if cnt > 1)
    duplicate_total_involved_rows = sum(cnt for cnt in dup_key_counts.values() if cnt > 1)

    # Tổng hợp theo thương hiệu & ngành hàng
    all_brands = sorted(set(meta_products_by_brand.keys()) | set(reviews_by_brand.keys()))
    by_brand_summary = {
        brand: {
            "product_count": meta_products_by_brand[brand],
            "product_pct": _pct(meta_products_by_brand[brand], meta_total),
            "review_count": reviews_by_brand[brand],
            "review_pct": _pct(reviews_by_brand[brand], review_total),
        }
        for brand in all_brands
    }

    all_categories = sorted(set(meta_products_by_category.keys()) | set(reviews_by_category.keys()))
    by_category_summary = {
        cat: {
            "product_count": meta_products_by_category[cat],
            "product_pct": _pct(meta_products_by_category[cat], meta_total),
            "review_count": reviews_by_category[cat],
            "review_pct": _pct(reviews_by_category[cat], review_total),
        }
        for cat in all_categories
    }

    # Top 15 raw store values để minh họa độ nhiễu dữ liệu gốc (phục vụ Data Cleaning)
    top_raw_stores = [
        {
            "store": store_name,
            "product_count": meta_products_by_raw_store[store_name],
            "review_count": reviews_by_raw_store[store_name],
        }
        for store_name, _ in reviews_by_raw_store.most_common(15)
    ]

    # Chuẩn hóa phân phối 1-5 sao
    ordered_rating_dist = {
        f"{star}_star": {
            "count": rating_dist[f"{star}_star"],
            "pct": _pct(rating_dist[f"{star}_star"], review_total),
        }
        for star in range(1, 6)
    }
    if rating_dist["invalid_or_null"] > 0:
        ordered_rating_dist["invalid_or_null"] = {
            "count": rating_dist["invalid_or_null"],
            "pct": _pct(rating_dist["invalid_or_null"], review_total),
        }

    profile: Dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "dataset": {
            "source": DATASET_REPO,
            "meta_config": META_CONFIG,
            "review_config": REVIEW_CONFIG,
            "meta_file": str(meta_path),
            "reviews_file": str(reviews_path),
        },
        "extraction_run_stats": run_stats,
        "overview": {
            "total_filtered_products": meta_total,
            "total_collected_reviews": review_total,
            "avg_reviews_per_product": round(review_total / meta_total, 2) if meta_total > 0 else 0.0,
        },
        "breakdown_by_brand": by_brand_summary,
        "top_raw_store_values": top_raw_stores,
        "breakdown_by_category": by_category_summary,
        "rating_analysis": {
            "distribution": ordered_rating_dist,
            "sentiment_proxy": {
                "negative_1_to_3_stars": {
                    "count": negative_count,
                    "pct": _pct(negative_count, review_total),
                },
                "positive_4_to_5_stars": {
                    "count": positive_count,
                    "pct": _pct(positive_count, review_total),
                },
                "invalid_or_null": {
                    "count": other_rating_count,
                    "pct": _pct(other_rating_count, review_total),
                },
            },
        },
        "completeness": {
            "reviews": _build_completeness_summary(
                review_total,
                review_profile_fields,
                review_nulls,
                review_empty_strs,
                review_empty_lists,
            ),
            "metadata": _build_completeness_summary(
                meta_total,
                META_REQUIRED_FIELDS,
                meta_nulls,
                meta_empty_strs,
                meta_empty_lists,
            ),
        },
        "duplicates_and_time_range": {
            "duplicate_key": ["user_id", "asin", "timestamp"],
            "suspected_duplicate_extra_rows": duplicate_extra_rows,
            "suspected_duplicate_extra_pct": _pct(duplicate_extra_rows, review_total),
            "suspected_duplicate_unique_keys": duplicate_unique_keys,
            "suspected_duplicate_total_involved_rows": duplicate_total_involved_rows,
            "min_timestamp_raw": min_ts,
            "min_timestamp_utc": _timestamp_to_utc_iso(min_ts),
            "max_timestamp_raw": max_ts,
            "max_timestamp_utc": _timestamp_to_utc_iso(max_ts),
            "invalid_or_null_timestamp_count": invalid_ts_count,
        },
    }

    # Lưu file JSON
    report_json_path.parent.mkdir(parents=True, exist_ok=True)
    with report_json_path.open("w", encoding="utf-8") as fjson:
        json.dump(profile, fjson, ensure_ascii=False, indent=2)

    # Lưu file Markdown
    md_content = render_markdown_report(profile)
    report_md_path.parent.mkdir(parents=True, exist_ok=True)
    with report_md_path.open("w", encoding="utf-8") as fmd:
        fmd.write(md_content)

    logger.info("Đã lưu báo cáo Profiling JSON: %s", report_json_path)
    logger.info("Đã lưu báo cáo Profiling Markdown: %s", report_md_path)

    return profile


def render_markdown_report(profile: Dict[str, Any]) -> str:
    """Chuyển đổi kết quả Initial Profiling thành báo cáo Markdown có bảng biểu rõ ràng."""
    ov = profile["overview"]
    ds = profile["dataset"]
    dup = profile["duplicates_and_time_range"]
    sent = profile["rating_analysis"]["sentiment_proxy"]

    lines: List[str] = [
        "# Initial Data Profiling Report",
        "",
        f"- **Generated at (UTC):** `{profile['generated_at_utc']}`",
        f"- **Dataset:** `{ds['source']}` (`{ds['meta_config']}` & `{ds['review_config']}`)",
        f"- **Total Filtered Products:** `{ov['total_filtered_products']:,}`",
        f"- **Total Collected Reviews:** `{ov['total_collected_reviews']:,}`",
        f"- **Avg Reviews / Product:** `{ov['avg_reviews_per_product']}`",
        "",
        "## 1. Thống kê theo Thương hiệu mục tiêu (Normalized Brand)",
        "",
        "| Thương hiệu | Số sản phẩm | Tỷ lệ SP (%) | Số Reviews | Tỷ lệ Review (%) |",
        "|---|---:|---:|---:|---:|",
    ]

    for brand, stats in profile["breakdown_by_brand"].items():
        lines.append(
            f"| {brand} | {stats['product_count']:,} | {stats['product_pct']:.2f}% "
            f"| {stats['review_count']:,} | {stats['review_pct']:.2f}% |"
        )

    lines.extend(
        [
            "",
            "### Top 15 giá trị trường `store` gốc (Raw Store Variations)",
            "",
            "| Raw `store` | Số sản phẩm | Số Reviews |",
            "|---|---:|---:|",
        ]
    )
    for item in profile["top_raw_store_values"]:
        lines.append(
            f"| {item['store']} | {item['product_count']:,} | {item['review_count']:,} |"
        )

    lines.extend(
        [
            "",
            "## 2. Thống kê theo 5 Nhóm ngành hàng chính",
            "",
            "| Nhóm ngành hàng | Số sản phẩm | Tỷ lệ SP (%) | Số Reviews | Tỷ lệ Review (%) |",
            "|---|---:|---:|---:|---:|",
        ]
    )
    for cat, stats in profile["breakdown_by_category"].items():
        lines.append(
            f"| {cat} | {stats['product_count']:,} | {stats['product_pct']:.2f}% "
            f"| {stats['review_count']:,} | {stats['review_pct']:.2f}% |"
        )

    lines.extend(
        [
            "",
            "## 3. Phân phối điểm đánh giá (Rating Distribution)",
            "",
            "| Mức đánh giá | Số lượng | Tỷ lệ (%) |",
            "|---|---:|---:|",
        ]
    )
    for bucket, stats in profile["rating_analysis"]["distribution"].items():
        lines.append(f"| `{bucket}` | {stats['count']:,} | {stats['pct']:.2f}% |")

    lines.extend(
        [
            "",
            "### Tỷ lệ Review Tiêu cực (1–3 sao) vs Tích cực (4–5 sao)",
            "",
            f"- **Tiêu cực (1–3 sao):** `{sent['negative_1_to_3_stars']['count']:,}` ({sent['negative_1_to_3_stars']['pct']:.2f}%)",
            f"- **Tích cực (4–5 sao):** `{sent['positive_4_to_5_stars']['count']:,}` ({sent['positive_4_to_5_stars']['pct']:.2f}%)",
            f"- **Thiếu / Bất thường:** `{sent['invalid_or_null']['count']:,}` ({sent['invalid_or_null']['pct']:.2f}%)",
            "",
            "## 4. Độ đầy đủ dữ liệu (Completeness) - Tập Reviews",
            "",
            "| Trường | `null` (%) | Chuỗi rỗng `\"\"` (%) | Mảng rỗng `[]` (%) | Tổng thiếu/rỗng (%) | Độ đầy đủ (%) |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    for field, st in profile["completeness"]["reviews"].items():
        lines.append(
            f"| `{field}` | {st['null_pct']:.2f}% | {st['empty_str_pct']:.2f}% "
            f"| {st['empty_list_pct']:.2f}% | {st['total_missing_or_empty_pct']:.2f}% "
            f"| {st['completeness_pct']:.2f}% |"
        )

    lines.extend(
        [
            "",
            "### Độ đầy đủ dữ liệu (Completeness) - Tập Metadata",
            "",
            "| Trường | `null` (%) | Chuỗi rỗng `\"\"` (%) | Mảng rỗng `[]` (%) | Tổng thiếu/rỗng (%) | Độ đầy đủ (%) |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    for field, st in profile["completeness"]["metadata"].items():
        lines.append(
            f"| `{field}` | {st['null_pct']:.2f}% | {st['empty_str_pct']:.2f}% "
            f"| {st['empty_list_pct']:.2f}% | {st['total_missing_or_empty_pct']:.2f}% "
            f"| {st['completeness_pct']:.2f}% |"
        )

    lines.extend(
        [
            "",
            "## 5. Nghi ngờ trùng lặp & Khoảng thời gian dữ liệu",
            "",
            f"- **Khóa kiểm tra trùng lặp:** `({', '.join(dup['duplicate_key'])})`",
            f"- **Số bản ghi thừa nghi ngờ trùng lặp (extra rows):** `{dup['suspected_duplicate_extra_rows']:,}` ({dup['suspected_duplicate_extra_pct']:.2f}%)",
            f"- **Số khóa duy nhất có lặp lại:** `{dup['suspected_duplicate_unique_keys']:,}`",
            f"- **Tổng số dòng nằm trong các nhóm trùng lặp:** `{dup['suspected_duplicate_total_involved_rows']:,}`",
            f"- **Min Timestamp:** `{dup['min_timestamp_raw']}` (`{dup['min_timestamp_utc']}`)",
            f"- **Max Timestamp:** `{dup['max_timestamp_raw']}` (`{dup['max_timestamp_utc']}`)",
            f"- **Số bản ghi thiếu/lỗi timestamp:** `{dup['invalid_or_null_timestamp_count']:,}`",
            "",
        ]
    )

    return "\n".join(lines)


def print_console_summary(profile: Dict[str, Any]) -> None:
    """In tóm tắt báo cáo Initial Data Profiling ra console dễ đọc."""
    ov = profile["overview"]
    sent = profile["rating_analysis"]["sentiment_proxy"]
    dup = profile["duplicates_and_time_range"]

    sep = "=" * 78
    print(f"\n{sep}")
    print("INITIAL DATA PROFILING SUMMARY - AMAZON REVIEWS 2023")
    print(sep)
    print(f"Tổng sản phẩm lọc được : {ov['total_filtered_products']:,}")
    print(f"Tổng reviews thu thập  : {ov['total_collected_reviews']:,}")
    print(f"Trung bình rev/sản phẩm: {ov['avg_reviews_per_product']}")

    print("\n--- 1. Phân bố theo Thương hiệu ---")
    for brand, st in profile["breakdown_by_brand"].items():
        print(
            f"  {brand:<12} | Products: {st['product_count']:>6,} ({st['product_pct']:>5.2f}%) "
            f"| Reviews: {st['review_count']:>8,} ({st['review_pct']:>5.2f}%)"
        )

    print("\n--- 2. Phân bố theo 5 Nhóm ngành hàng ---")
    for cat, st in profile["breakdown_by_category"].items():
        print(
            f"  {cat:<48} | Prod: {st['product_count']:>5,} | Rev: {st['review_count']:>8,} ({st['review_pct']:>5.2f}%)"
        )

    print("\n--- 3. Phân phối Rating & Tỷ lệ Tiêu cực/Tích cực ---")
    for bucket, st in profile["rating_analysis"]["distribution"].items():
        print(f"  {bucket:<16}: {st['count']:>8,} ({st['pct']:>5.2f}%)")
    print(
        f"  => Tiêu cực (1-3 sao): {sent['negative_1_to_3_stars']['count']:,} "
        f"({sent['negative_1_to_3_stars']['pct']:.2f}%) | "
        f"Tích cực (4-5 sao): {sent['positive_4_to_5_stars']['count']:,} "
        f"({sent['positive_4_to_5_stars']['pct']:.2f}%)"
    )

    print("\n--- 4. Độ đầy đủ các trường Reviews (% null / empty_str / empty_list) ---")
    for field, st in profile["completeness"]["reviews"].items():
        print(
            f"  {field:<18} | null: {st['null_pct']:>5.2f}% | empty_str: {st['empty_str_pct']:>5.2f}% "
            f"| empty_list: {st['empty_list_pct']:>5.2f}% | missing_total: {st['total_missing_or_empty_pct']:>5.2f}%"
        )

    print("\n--- 5. Trùng lặp & Khoảng thời gian ---")
    print(
        f"  Duplicate extra rows (user_id+asin+timestamp): "
        f"{dup['suspected_duplicate_extra_rows']:,} ({dup['suspected_duplicate_extra_pct']:.2f}%)"
    )
    print(f"  Min timestamp : {dup['min_timestamp_raw']} ({dup['min_timestamp_utc']})")
    print(f"  Max timestamp : {dup['max_timestamp_raw']} ({dup['max_timestamp_utc']})")
    print(f"{sep}\n")


# =============================================================================
# MAIN ORCHESTRATION
# =============================================================================


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Điểm khởi chạy chính của pipeline Data Extraction & Initial Profiling."""
    args = parse_args(argv)

    output_dir: Path = args.output_dir.resolve()
    raw_dir = output_dir / "data" / "raw"
    reports_dir = output_dir / "reports"
    logs_dir = output_dir / "logs"

    meta_path = raw_dir / "filtered_products_meta.jsonl"
    reviews_path = raw_dir / "raw_reviews_sample.jsonl"
    report_json_path = reports_dir / "initial_data_profiling.json"
    report_md_path = reports_dir / "initial_data_profiling.md"
    log_file = logs_dir / "extract_and_profile.log"

    logger = setup_logging(args.log_level, log_file=log_file)
    pipeline_start = time.perf_counter()

    logger.info("Khởi chạy pipeline Data Extraction & Initial Profiling.")
    logger.info("Output directory: %s", output_dir)

    try:
        # Giai đoạn 1: Metadata
        if args.skip_meta_extraction:
            logger.info("Cờ --skip-meta-extraction được bật. Nạp metadata từ file sẵn có...")
            product_index = load_existing_metadata_index(meta_path, logger)
        else:
            product_index = extract_filtered_metadata(
                meta_output_path=meta_path,
                max_products=args.max_products,
                max_scan_meta=args.max_scan_meta,
                logger=logger,
            )

        if not product_index:
            logger.error("Không thu thập được sản phẩm mục tiêu nào ở Giai đoạn 1. Dừng pipeline.")
            return 1

        # Giai đoạn 2: Reviews
        review_run_stats = extract_raw_reviews(
            valid_parent_asins=set(product_index.keys()),
            reviews_output_path=reviews_path,
            target_reviews=args.target_reviews,
            max_scan_reviews=args.max_scan_reviews,
            logger=logger,
        )

        # Giai đoạn 3: Initial Profiling Report
        run_stats = {
            "target_reviews_arg": args.target_reviews,
            "max_products_arg": args.max_products,
            "max_scan_meta_arg": args.max_scan_meta,
            "max_scan_reviews_arg": args.max_scan_reviews,
            **review_run_stats,
            "total_elapsed_seconds": round(time.perf_counter() - pipeline_start, 2),
        }
        profile = generate_profiling_report(
            meta_path=meta_path,
            reviews_path=reviews_path,
            report_json_path=report_json_path,
            report_md_path=report_md_path,
            run_stats=run_stats,
            logger=logger,
        )
        print_console_summary(profile)

        logger.info(
            "Pipeline hoàn tất thành công trong %.2f giây.",
            time.perf_counter() - pipeline_start,
        )
        return 0

    except KeyboardInterrupt:
        logger.warning("Người dùng đã ngắt tiến trình (KeyboardInterrupt). Đang thoát an toàn...")
        return 130
    except Exception:  # noqa: BLE001
        logger.exception("Pipeline gặp lỗi nghiêm trọng không thể phục hồi.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
