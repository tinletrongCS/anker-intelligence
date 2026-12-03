#!/usr/bin/env python3
"""
Shared Configuration & Data Contract v1.0 Utilities
===================================================
Cấu hình dùng chung cho toàn bộ pipeline Kafka KRaft + PostgreSQL:
- Kafka bootstrap server & topics khớp anker-intelligence (reviews.*.v1 / pipeline.dlq.v1)
- PostgreSQL connection settings (đọc từ biến môi trường hoặc dùng mặc định Docker Compose)
- Chuẩn hóa thương hiệu, nhận diện gian hàng chính hãng (is_official_store),
  chuẩn hóa 5 ngành hàng, làm sạch HTML, và sinh khóa tất định review_id (SHA-256).
"""

from __future__ import annotations

import hashlib
import html
import logging
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from dotenv import load_dotenv

load_dotenv()

# =============================================================================
# INFRASTRUCTURE CONFIG (Matches docker-compose.yml)
# =============================================================================

KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Khớp naming anker-intelligence (R1 Kafka contract).
TOPIC_RAW: str = os.getenv("KAFKA_TOPIC_RAW", "reviews.raw.v1")
TOPIC_CLEANED: str = os.getenv("KAFKA_TOPIC_CLEANED", "reviews.cleaned.v1")
TOPIC_DLQ: str = os.getenv("KAFKA_TOPIC_DLQ", "pipeline.dlq.v1")
TOPIC_ABSA_REQUESTS_LIVE: str = os.getenv("KAFKA_TOPIC_ABSA_LIVE", "absa.requests.live.v1")
TOPIC_ABSA_REQUESTS_BULK: str = os.getenv("KAFKA_TOPIC_ABSA_BULK", "absa.requests.bulk.v1")
TOPIC_ABSA_RESULTS: str = os.getenv("KAFKA_TOPIC_ABSA_RESULTS", "absa.results.v1")
TOPIC_SILVER_CLEAN: str = os.getenv("KAFKA_TOPIC_SILVER_CLEAN", "silver.anker.reviews.clean.v1")
TOPIC_SILVER_FILTERED: str = os.getenv(
    "KAFKA_TOPIC_SILVER_FILTERED", "silver.anker.reviews.filtered.v1"
)

PG_HOST: str = os.getenv("POSTGRES_HOST", "127.0.0.1")
PG_PORT: int = int(os.getenv("POSTGRES_PORT", "5433"))
PG_DB: str = os.getenv("POSTGRES_DB", "amazon_reviews_db")
PG_USER: str = os.getenv("POSTGRES_USER", "bigdata_user")
PG_PASSWORD: str = os.getenv("POSTGRES_PASSWORD", "bigdata_pass")


@dataclass(frozen=True)
class PgConfig:
    host: str = PG_HOST
    port: int = PG_PORT
    dbname: str = PG_DB
    user: str = PG_USER
    password: str = PG_PASSWORD

    def to_psycopg_kwargs(self) -> Dict[str, Any]:
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": self.password,
        }


# =============================================================================
# DATA CONTRACT — BRAND + TAXONOMY v2 (handoff cho DE / AI)
# =============================================================================

# Chỉ tin `store`. Title kiểu "Case Compatible with Anker" không được gán brand Anker.
# ROAV và Soundcore là thương hiệu con của Anker; ngành của chúng vẫn phải rơi vào 5 mã v2
# thì mới vào file bàn giao (tai nghe / hub bị loại ở bước phân ngành).
OFFICIAL_STORE_PATTERNS: List[Tuple[str, re.Pattern[str]]] = [
    ("Anker", re.compile(r"\b(anker|roav|soundcore)\b", re.IGNORECASE)),
    ("Baseus", re.compile(r"\bbaseus\b", re.IGNORECASE)),
    ("UGREEN", re.compile(r"\bugreen\b", re.IGNORECASE)),
    ("Logitech", re.compile(r"\blogitech\b", re.IGNORECASE)),
    ("SoundPEATS", re.compile(r"\bsoundpeats\b", re.IGNORECASE)),
]

# 5 mã category_id mà taxonomy v2 và script DE (`bronze_silver_kafka_pg.py`) chấp nhận.
V2_CATEGORY_IDS: Tuple[str, ...] = (
    "wired_charger",
    "wireless_charger",
    "power_bank",
    "cable",
    "phone_case",
)

# Gợi ý yếu khi title/categories không đủ từ khóa. FAST_CHARGER cố ý không có ở đây:
# bucket cũ trộn sạc có dây, sạc không dây và cáp — không được đổ hết sang wired_charger.
_LEGACY_CATEGORY_HINT: Dict[str, str] = {
    "Pin sạc dự phòng (Power Bank)": "power_bank",
    "POWER_BANK": "power_bank",
    "PORTABLE_CHARGER": "power_bank",
    "Cáp sạc & truyền dữ liệu (Charging & Data Cable)": "cable",
    "CHARGING_CABLE": "cable",
    "CABLE": "cable",
    "USB_CABLE": "cable",
}

_NON_PHONE_CASE = re.compile(
    r"\b(?:travel\s+case|carrying\s+case|storage\s+(?:bag|case)|organizer|pouch|"
    r"sleeve|box\s+only|case\s+compatible\s+with|eva\s+case)\b",
    re.IGNORECASE,
)
_PHONE_CASE = re.compile(
    r"\b(?:phone\s+case|magsafe\s+case|clear\s+case|slim\s+case|bumper\s+case)\b"
    r"|\bcase\s+for\s+(?:the\s+)?(?:iphone|galaxy|pixel|samsung)\b"
    r"|\b(?:iphone|galaxy|pixel|samsung)\b[^|]{0,48}\bcase\b"
    r"|\bcase\b[^|]{0,48}\b(?:iphone|galaxy|pixel|samsung)\b",
    re.IGNORECASE,
)
_OUT_OF_SCOPE = re.compile(
    r"\b(?:earbuds?|earphones?|headphones?|headsets?|soundcore|bluetooth\s+speaker|"
    r"usb-?c?\s+hub|docking\s+station|multiport\s+hub|power\s*expand|"
    r"webcam|projector|dash\s*cam|dashcam)\b",
    re.IGNORECASE,
)
_POWER_BANK = re.compile(
    r"\b(?:power\s*banks?|powercore|portable\s+charg\w*|battery\s+packs?)\b",
    re.IGNORECASE,
)
_CABLE_WORD = re.compile(r"\b(?:cables?|cords?)\b", re.IGNORECASE)
_CABLE_LINE = re.compile(r"\bpower\s*lines?\b", re.IGNORECASE)
_CABLE_PRODUCT = re.compile(
    r"\b(?:charging|charger|data|sync|usb-?c?|lightning|nylon|braided)\s+cables?\b",
    re.IGNORECASE,
)
_CABLE_ACCESSORY = re.compile(
    r"\b(?:with|includes|including|plus)\b.{0,40}\bcables?\b|\bcables?\s+included\b",
    re.IGNORECASE,
)
# Tín hiệu sạc không dây rõ (pad/stand/Qi/MagGo). Không dùng riêng chữ "wireless",
# kẻo củ sạc có dây ghi "supports wireless charging" bị kéo sang wireless_charger.
_WIRELESS_PAD = re.compile(
    r"\b(?:maggo|powerwave|power\s*touch|charging\s+pad|charging\s+stand|qi2|"
    r"wireless\s+charging\s+(?:pad|stand|station)|"
    r"(?:magsafe|mag-safe|magnetic)\s+charg\w*)\b"
    r"|\bqi\b[^|]{0,24}\bcharg",
    re.IGNORECASE,
)
_WIRELESS_SOFT = re.compile(r"\bwireless\s+charg\w*", re.IGNORECASE)
_BRICK = re.compile(
    r"\b(?:wall\s+charg\w*|car\s+charg\w*|power\s*drive|powerdrive|powerport|"
    r"charging\s+brick|charging\s+station|ac\s+adapter)\b|\bgan\b|\bnano\b",
    re.IGNORECASE,
)
_WIRED = re.compile(
    r"\b(?:wall\s+charg\w*|car\s+charg\w*|power\s*drive|powerdrive|powerport|"
    r"charg\w*|charging\s+brick|charging\s+station|ac\s+adapter|gan)\b|\bnano\b",
    re.IGNORECASE,
)

# Quy tắc làm sạch HTML + nhiễu text trước khi ghép full_text_for_nlp.
HTML_BR_PATTERN = re.compile(r"<\s*br\s*/?\s*>", re.IGNORECASE)
HTML_TAG_PATTERN = re.compile(r"<[^>]+>")
MULTI_SPACE_PATTERN = re.compile(r"[ \t\r\f\v]+")
MULTI_NEWLINE_PATTERN = re.compile(r"\n{3,}")
_EMPTY_TOKEN = re.compile(r"^(?:none|n/?a|null|nan)$", re.IGNORECASE)
# Lộ sao: chữ (Five Stars), số (5 stars), ký tự (* / ★ / ⭐), cho phép đuôi dấu câu & emoji.
_STAR_TITLE = re.compile(
    r"^(?:"
    r"(?:one|two|three|four|five|[1-5])\s*stars?"
    r"|[*\u2605\u2B50⭐★☆]{1,5}"
    r")"
    r"[\W\d\s\uFE0F👍👌🔥❤💯👏🙏]*$",
    re.IGNORECASE | re.UNICODE,
)
_VIDEO_TAG = re.compile(r"\[\[VIDEOID:[^\]]*\]\]", re.IGNORECASE)
_ASIN_TAG = re.compile(r"\[\[ASIN:[A-Z0-9]{10}(?:\s+([^\]]*))?\]\]", re.IGNORECASE)
_URL = re.compile(r"(?:https?://|www\.)[^\s<>\"']+", re.IGNORECASE)
_EMAIL = re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")
_PHONE = re.compile(
    r"(?<![\w/])(?:\+\d{1,3}[\s.\-]\d{2,4}[\s.\-]\d{3,4}[\s.\-]\d{3,4}"
    r"|(?:\(\d{3}\)|\d{3})[\s.\-]\d{3}[\s.\-]\d{4})(?!\w)"
)

# Khoảng timestamp hợp lệ theo Data Contract v1.0 (ms): 2000-01-01 đến hiện tại + 1 ngày
MIN_VALID_TIMESTAMP_MS: int = 946_684_800_000  # 2000-01-01T00:00:00Z


def setup_logger(name: str, log_level: str = "INFO", log_file: Optional[Path] = None) -> logging.Logger:
    """Cấu hình logger chuẩn cho các service trong pipeline."""
    logger = logging.getLogger(name)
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


def utc_now_iso() -> str:
    """Trả về chuỗi timestamp hiện tại chuẩn UTC ISO-8601."""
    return datetime.now(timezone.utc).isoformat()


def compute_review_id(user_id: str, asin: str, raw_timestamp_ms: int) -> str:
    """
    Sinh khóa chính tất định `review_id` theo Data Contract v1.0:
    SHA-256(user_id + "|" + asin + "|" + raw_timestamp_ms)
    """
    payload = f"{user_id}|{asin}|{raw_timestamp_ms}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def clean_html_text(raw_text: Any) -> str:
    """
    Làm sạch chuỗi văn bản review:
    - Giải mã HTML entities (vd: &#34; -> ", &amp; -> &)
    - Đổi thẻ <br /> thành ký tự xuống dòng
    - Xóa toàn bộ thẻ HTML còn lại
    - Chuẩn hóa khoảng trắng và dòng trống thừa
    """
    if raw_text is None:
        return ""
    text = str(raw_text)
    if not text.strip():
        return ""
    text = html.unescape(text)
    text = HTML_BR_PATTERN.sub("\n", text)
    text = HTML_TAG_PATTERN.sub(" ", text)
    text = MULTI_SPACE_PATTERN.sub(" ", text)
    text = MULTI_NEWLINE_PATTERN.sub("\n\n", text)
    # Trim từng dòng
    lines = [line.strip() for line in text.split("\n")]
    return "\n".join(lines).strip()


def _collapse_ws(text: str) -> str:
    text = MULTI_SPACE_PATTERN.sub(" ", text)
    text = MULTI_NEWLINE_PATTERN.sub("\n\n", text)
    return "\n".join(line.strip() for line in text.split("\n")).strip()


def sanitize_review_field(raw_text: Any) -> str:
    """
    Làm sạch một trường title/text trước khi đưa vào NLP:
    HTML, token rỗng (None/N/A), thẻ [[VIDEOID]] / [[ASIN]], URL, email và số điện thoại.
    """
    text = clean_html_text(raw_text)
    if not text or _EMPTY_TOKEN.fullmatch(text):
        return ""
    text = _VIDEO_TAG.sub(" ", text)
    text = _ASIN_TAG.sub(lambda match: f" {(match.group(1) or '').strip()} ", text)
    text = _URL.sub(" ", text)
    text = _EMAIL.sub("[email]", text)
    text = _PHONE.sub("[phone]", text)
    text = _collapse_ws(text)
    if not text or _EMPTY_TOKEN.fullmatch(text):
        return ""
    return text


def _norm_cmp(text: str) -> str:
    return MULTI_SPACE_PATTERN.sub(" ", text).strip().casefold()


def title_is_duplicate_or_prefix(title: str, text: str) -> bool:
    """Title trùng nguyên văn, hoặc là tiền tố bị cắt bằng '...' / '…' của text."""
    if not title or not text:
        return False
    if _norm_cmp(title) == _norm_cmp(text):
        return True
    stripped = title.strip()
    if stripped.endswith("...") or stripped.endswith("…"):
        stem = _norm_cmp(stripped.rstrip(".…"))
        if stem and _norm_cmp(text).startswith(stem):
            return True
    return False


def compose_nlp_text(raw_title: Any, raw_text: Any) -> Tuple[str, str, str, bool]:
    """
    Ghép text cho model mà không lộ số sao và không lặp title.

    Trả về (review_title_clean, review_text_clean, full_text_for_nlp, is_empty_text).
    Title lộ sao (chữ/số/ký tự ★*⭐ + đuôi dấu câu) bị bỏ. Title trùng / tiền tố `...`
    cũng không được ghép vào `full_text_for_nlp`.
    """
    title = sanitize_review_field(raw_title)
    text = sanitize_review_field(raw_text)
    drop_title = bool(title and _STAR_TITLE.fullmatch(title)) or title_is_duplicate_or_prefix(
        title, text
    )
    title_kept = "" if drop_title else title
    if not text:
        full_text = title_kept
    elif title_kept:
        full_text = f"{title_kept}. {text}"
    else:
        full_text = text
    return title_kept, text, full_text, text == ""


def normalize_for_dedupe(text: str) -> str:
    return _norm_cmp(text)


def cross_listing_key(user_id: str, text: str, review_date: str) -> Optional[str]:
    """
    Khóa dedupe review đăng lặp trên nhiều listing:
    cùng user, cùng text đã chuẩn hóa, cùng ngày — khác parent_asin vẫn là một review.
    Text rỗng không gom, để tránh dính các review không có nội dung.
    """
    norm = normalize_for_dedupe(text)
    if not user_id or not norm or not review_date:
        return None
    payload = f"{user_id}|{norm}|{review_date}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _product_blob(title: Any, categories: Any) -> str:
    parts: List[str] = []
    if title is not None and str(title).strip():
        parts.append(str(title))
    if isinstance(categories, list):
        parts.extend(str(item) for item in categories if item is not None and str(item).strip())
    elif categories is not None and str(categories).strip():
        parts.append(str(categories))
    return " | ".join(parts)


def _is_cable_primary(blob: str) -> bool:
    has_line = bool(_CABLE_LINE.search(blob))
    has_word = bool(_CABLE_WORD.search(blob))
    if not has_line and not has_word:
        return False
    bundled = bool(_CABLE_ACCESSORY.search(blob)) and bool(_BRICK.search(blob) or _WIRELESS_PAD.search(blob))
    if bundled and not has_line and not _CABLE_PRODUCT.search(blob):
        return False
    if _WIRELESS_PAD.search(blob) and not has_line and not _CABLE_PRODUCT.search(blob):
        return False
    return True


def classify_category_id_v2(title: Any, categories: Any, raw_product_category: Any = None) -> Optional[str]:
    """
    Gán đúng 1 trong 5 mã taxonomy v2, hoặc None nếu ngoài phạm vi
    (tai nghe, hub/dock, hộp đựng, hãng không phải sạc/cáp/pin/ốp).

    Thứ tự cố ý tách cable và wireless ra khỏi cụm 'charger' trước,
    vì bucket FAST_CHARGER cũ nuốt cả sạc không dây lẫn cáp.
    """
    blob = _product_blob(title, categories)
    if _NON_PHONE_CASE.search(blob):
        return None
    if _PHONE_CASE.search(blob):
        return "phone_case"
    if _OUT_OF_SCOPE.search(blob):
        return None
    if _POWER_BANK.search(blob):
        return "power_bank"
    cable_primary = _is_cable_primary(blob)
    if _WIRELESS_PAD.search(blob) and not cable_primary:
        return "wireless_charger"
    if _WIRELESS_SOFT.search(blob) and not cable_primary and not _BRICK.search(blob):
        return "wireless_charger"
    if cable_primary:
        return "cable"
    if _WIRED.search(blob):
        return "wired_charger"

    hint = _LEGACY_CATEGORY_HINT.get(str(raw_product_category or "").strip())
    if hint in V2_CATEGORY_IDS:
        return hint
    return None


def normalize_product_brand_and_category(
    raw_store: Any,
    title: Any,
    categories: Any,
    matched_brand: Any,
    raw_product_category: Any,
) -> Tuple[str, bool, str, Optional[str]]:
    """
    Chuẩn hóa brand theo gian hàng, rồi gán `category_id` taxonomy v2.

    `matched_brand` từ bước extract (khớp title) không được dùng: đó là nguồn
    gán nhầm hãng thứ 3 thành Anker.

    Trả về (brand_normalized, is_official_store, product_category, category_id).
    `product_category` trùng `category_id` khi sản phẩm nằm trong 5 ngành;
    ngược lại là `OUT_OF_SCOPE` và `category_id` là None.
    """
    del matched_brand  # giữ chữ ký gọi từ load_products_meta; cố ý không dùng
    store_str = str(raw_store).strip() if raw_store is not None else ""

    official_brand: Optional[str] = None
    for canonical_brand, pattern in OFFICIAL_STORE_PATTERNS:
        if store_str and pattern.search(store_str):
            official_brand = canonical_brand
            break

    is_official_store = official_brand is not None
    brand_normalized = official_brand or "OTHER_THIRD_PARTY"

    category_id: Optional[str] = None
    if brand_normalized == "Anker" and is_official_store:
        category_id = classify_category_id_v2(title, categories, raw_product_category)

    if category_id in V2_CATEGORY_IDS:
        return brand_normalized, True, category_id, category_id
    return brand_normalized, is_official_store, "OUT_OF_SCOPE", None


HANDOFF_VIEW_SQL = """
DROP VIEW IF EXISTS silver_vw_prod_cleaned_reviews;
CREATE VIEW silver_vw_prod_cleaned_reviews AS
SELECT
    review_id,
    event_id,
    asin,
    parent_asin,
    user_id,
    brand_normalized,
    is_official_store,
    product_category,
    rating,
    is_negative_review,
    review_title_clean,
    review_text_clean,
    full_text_for_nlp,
    is_empty_text,
    text_char_length,
    has_images,
    image_count,
    helpful_vote,
    verified_purchase,
    raw_timestamp_ms,
    review_timestamp_utc,
    review_date,
    ingest_timestamp,
    cleaned_timestamp,
    db_written_at,
    batch_id,
    is_test,
    category_id
FROM (
    SELECT
        r.review_id,
        r.event_id,
        r.asin,
        r.parent_asin,
        r.user_id,
        p.brand_normalized,
        p.is_official_store,
        p.category_id AS product_category,
        r.rating,
        r.is_negative_review,
        r.review_title_clean,
        r.review_text_clean,
        r.full_text_for_nlp,
        r.is_empty_text,
        r.text_char_length,
        r.has_images,
        r.image_count,
        r.helpful_vote,
        r.verified_purchase,
        r.raw_timestamp_ms,
        r.review_timestamp_utc,
        r.review_date,
        r.ingest_timestamp,
        r.cleaned_timestamp,
        r.db_written_at,
        r.batch_id,
        r.is_test,
        p.category_id,
        ROW_NUMBER() OVER (
            PARTITION BY
                r.user_id,
                CASE
                    WHEN length(trim(r.review_text_clean)) > 0
                        THEN lower(regexp_replace(r.review_text_clean, '\\s+', ' ', 'g'))
                    ELSE r.review_id
                END,
                r.review_date
            ORDER BY
                r.verified_purchase DESC,
                r.is_empty_text ASC,
                r.text_char_length DESC,
                r.helpful_vote DESC,
                r.ingest_timestamp DESC
        ) AS _dedupe_rn
    FROM silver_fact_cleaned_reviews r
    JOIN de_lakehouse.bronze_dim_products p ON p.parent_asin = r.parent_asin
    WHERE r.is_test = FALSE
      AND p.brand_normalized = 'Anker'
      AND p.is_official_store = TRUE
      AND p.category_id IN (
          'wired_charger', 'wireless_charger', 'power_bank', 'cable', 'phone_case'
      )
) ranked
WHERE _dedupe_rn = 1;
"""


# Quy ước đặt tên (02/12/2026): tiền tố theo tầng dữ liệu.
#   bronze_* : schema de_lakehouse — CHỈ dữ liệu thô: bronze_raw_reviews (review gốc) + bronze_dim_products.
#   silver_* : schema public (Postgres local của R1) — dữ liệu đã làm sạch.
#   gold_*   : bảng serving trên Neon (R2 sync), không do R1 tạo.

# Đổi tên một lần cho DB local đã chạy theo tên cũ (dim_products, fact_cleaned_reviews, de_lakehouse.silver_*).
# Chạy lại an toàn: mỗi bước chỉ làm khi còn tên cũ và chưa có tên mới.
LEGACY_RENAME_SQL = """
CREATE SCHEMA IF NOT EXISTS de_lakehouse;
DO $$
BEGIN
    IF to_regclass('public.dim_products') IS NOT NULL AND to_regclass('de_lakehouse.bronze_dim_products') IS NULL THEN
        ALTER TABLE public.dim_products RENAME TO bronze_dim_products;
        ALTER TABLE public.bronze_dim_products SET SCHEMA de_lakehouse;
    END IF;
    IF to_regclass('public.fact_cleaned_reviews') IS NOT NULL
       AND to_regclass('public.silver_fact_cleaned_reviews') IS NULL THEN
        ALTER TABLE public.fact_cleaned_reviews RENAME TO silver_fact_cleaned_reviews;
    END IF;
    IF to_regclass('de_lakehouse.silver_reviews_clean') IS NOT NULL
       AND to_regclass('public.silver_reviews_clean') IS NULL THEN
        ALTER TABLE de_lakehouse.silver_reviews_clean SET SCHEMA public;
    END IF;
    IF to_regclass('de_lakehouse.silver_reviews_filtered') IS NOT NULL
       AND to_regclass('public.silver_reviews_filtered') IS NULL THEN
        ALTER TABLE de_lakehouse.silver_reviews_filtered SET SCHEMA public;
    END IF;
END $$;
DROP VIEW IF EXISTS public.vw_prod_cleaned_reviews;
DROP VIEW IF EXISTS de_lakehouse.vw_silver_reviews_for_gold;
"""

# Bronze raw: mỗi review gốc đúng như file nguồn (payload), kèm metadata lúc đẩy lên Kafka.
# raw_hash = sha256(payload chuẩn hóa) -> đẩy lại cùng file không nhân bản; review bị sửa (text khác) vẫn có dòng riêng.
BRONZE_RAW_DDL = """
CREATE SCHEMA IF NOT EXISTS de_lakehouse;
CREATE TABLE IF NOT EXISTS de_lakehouse.bronze_raw_reviews (
    raw_hash             CHAR(64) PRIMARY KEY,
    event_id             UUID NOT NULL,
    parent_asin          TEXT,
    asin                 TEXT,
    user_id              TEXT,
    review_timestamp_ms  BIGINT,
    batch_id             TEXT NOT NULL,
    is_test              BOOLEAN NOT NULL DEFAULT FALSE,
    ingest_timestamp     TIMESTAMPTZ NOT NULL,
    source_topic         TEXT NOT NULL,
    payload              JSONB NOT NULL,
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_bronze_raw_batch ON de_lakehouse.bronze_raw_reviews (batch_id);
CREATE INDEX IF NOT EXISTS idx_bronze_raw_parent ON de_lakehouse.bronze_raw_reviews (parent_asin);
"""


SILVER_DDL = """
-- Silver #1: review đã clean (Anker + 5 ngành). AI chưa chạy vẫn nằm đây.
CREATE TABLE IF NOT EXISTS public.silver_reviews_clean (
    review_key           TEXT PRIMARY KEY,
    event_id             TEXT,
    product_key          TEXT NOT NULL,
    parent_asin          TEXT NOT NULL,
    asin                 TEXT,
    brand_normalized     TEXT NOT NULL,
    category_id          TEXT NOT NULL,
    raw_product_category TEXT,
    product_title        TEXT,
    rating               INTEGER,
    review_title_clean   TEXT,
    review_text_clean    TEXT,
    full_text_for_nlp    TEXT,
    content_hash         TEXT NOT NULL,
    has_text             BOOLEAN NOT NULL,
    review_created_at    TIMESTAMPTZ,
    fetched_at           TIMESTAMPTZ,
    batch_id             TEXT,
    ingest_mode          TEXT,
    processed_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.silver_reviews_filtered (
    review_key           TEXT PRIMARY KEY,
    event_id             TEXT,
    product_key          TEXT,
    parent_asin          TEXT,
    brand_normalized     TEXT,
    raw_product_category TEXT,
    product_title        TEXT,
    filter_reason        TEXT NOT NULL,
    is_test              BOOLEAN,
    batch_id             TEXT,
    processed_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Kết quả ABSA không lưu ở local: absa_results_consumer ghi thẳng public.absa_prediction + absa_aspect (serving).
"""


def ensure_bronze_raw_schema(conn: Any) -> None:
    """Tạo de_lakehouse.bronze_raw_reviews nếu chưa có (bronze_ingest gọi trước khi ghi)."""
    with conn.cursor() as cur:
        cur.execute(BRONZE_RAW_DDL)
    conn.commit()


def ensure_silver_schema(conn: Any) -> None:
    """Chỉ bảng Silver (public.silver_reviews_clean/filtered): tạo nếu chưa có, bổ sung cột còn thiếu.

    Dùng cho DB không có bảng vận hành của R1 (vd. Neon: Silver + Gold), nơi ensure_handoff_schema không chạy được.
    """
    with conn.cursor() as cur:
        cur.execute(SILVER_DDL)
        cur.execute("ALTER TABLE public.silver_reviews_clean ADD COLUMN IF NOT EXISTS ingest_mode TEXT")
        cur.execute("ALTER TABLE public.silver_reviews_clean ADD COLUMN IF NOT EXISTS product_title TEXT")
        cur.execute("ALTER TABLE public.silver_reviews_filtered ADD COLUMN IF NOT EXISTS product_title TEXT")
    conn.commit()


def ensure_handoff_schema(conn: Any) -> None:
    """Đổi tên bảng cũ, cột category v2 + khóa dedupe xuyên listing, view bàn giao, bảng bronze/silver."""
    with conn.cursor() as cur:
        cur.execute(LEGACY_RENAME_SQL)
        cur.execute("ALTER TABLE de_lakehouse.bronze_dim_products ADD COLUMN IF NOT EXISTS category_id VARCHAR(32)")
        cur.execute("ALTER TABLE silver_fact_cleaned_reviews ADD COLUMN IF NOT EXISTS category_id VARCHAR(32)")
        cur.execute("ALTER TABLE silver_fact_cleaned_reviews ADD COLUMN IF NOT EXISTS cross_listing_key VARCHAR(64)")
        cur.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS uq_reviews_cross_listing
                ON silver_fact_cleaned_reviews (cross_listing_key)
                WHERE cross_listing_key IS NOT NULL AND is_test = FALSE
            """
        )
        drop_sql, create_sql = HANDOFF_VIEW_SQL.split("CREATE VIEW", 1)
        cur.execute(drop_sql)
        cur.execute("CREATE VIEW" + create_sql)
        cur.execute(BRONZE_RAW_DDL)
        cur.execute(SILVER_DDL)
    conn.commit()


def nlp_text_for_hash(full_text: Any, text_clean: Any = "") -> str:
    """Text dùng tính content_hash — khớp README R1/R2: full_text_for_nlp rồi fallback text_clean."""
    primary = str(full_text or "").strip()
    if primary:
        return primary
    return str(text_clean or "").strip()


def compute_content_hash(full_text: Any, text_clean: Any = "") -> str:
    """content_hash = md5(text) hex chữ thường UTF-8 (README anker-intelligence §9 R1)."""
    payload = nlp_text_for_hash(full_text, text_clean).encode("utf-8")
    return hashlib.md5(payload, usedforsecurity=False).hexdigest()


def infer_ingest_mode(batch_id: Any) -> str:
    bid = str(batch_id or "").lower()
    if "replay" in bid or "live" in bid:
        return "live"
    return "backfill"


def is_silver_clean_eligible(row: Dict[str, Any]) -> bool:
    """Anker official + đúng 5 category_id taxonomy v2 + không phải test."""
    if row.get("is_test"):
        return False
    if str(row.get("brand_normalized") or "") != "Anker":
        return False
    if not bool(row.get("is_official_store")):
        return False
    return str(row.get("category_id") or "") in V2_CATEGORY_IDS


def build_silver_clean_record(row: Dict[str, Any]) -> Dict[str, Any]:
    """Payload Silver clean (PG + Kafka) khớp DE bronze_silver_kafka_pg."""
    parent = str(row["parent_asin"])
    full_text = row.get("full_text_for_nlp") or ""
    text_clean = row.get("review_text_clean") or ""
    has_text = not bool(row.get("is_empty_text")) and bool(str(text_clean).strip())
    content_hash = compute_content_hash(full_text, text_clean)
    ingest_mode = infer_ingest_mode(row.get("batch_id"))
    return {
        "review_key": row["review_id"],  # DE dùng review_id DI làm review_key
        "event_id": row.get("event_id"),
        "product_key": f"amazon:{parent}",
        "parent_asin": parent,
        "asin": row.get("asin"),
        "brand_normalized": "Anker",
        "category_id": row["category_id"],
        "raw_product_category": row.get("product_category"),
        "product_title": None,
        "rating": row.get("rating"),
        "review_title_clean": row.get("review_title_clean"),
        "review_text_clean": text_clean,
        "full_text_for_nlp": full_text,
        "content_hash": content_hash,
        "has_text": has_text,
        "review_created_at": row.get("review_timestamp_utc"),
        "fetched_at": row.get("cleaned_timestamp") or row.get("ingest_timestamp"),
        "batch_id": row.get("batch_id"),
        "ingest_mode": ingest_mode,
    }


def text_for_absa_model(text: str) -> str:
    """Text gửi AI: đổi dấu " thành '.

    Model E1 chép evidence nguyên văn nhưng không escape " trong JSON -> output hỏng (invalid_output, 25/28 lỗi
    production 2026-12-02). Chỉ đổi text trong request; Silver, content_hash và text hiển thị giữ nguyên dấu ".
    """
    return text.replace('"', "'")


def build_absa_request(silver_row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """absa_request_v1 — khi có text cho NLP (full_text_for_nlp, không có thì review_text_clean).

    Không dựa vào has_text (chỉ xét thân review): review chỉ có tiêu đề vẫn được phân tích, khớp với Gold
    (review_revision.text = cùng text này, nên Gold tính nó là review có text đang chờ ABSA).
    AI chưa lưu thì request nằm trên Kafka bulk/live."""
    text = nlp_text_for_hash(silver_row.get("full_text_for_nlp"), silver_row.get("review_text_clean"))
    if not text:
        return None
    return {
        "schema_version": "absa_request_v1",
        "review_key": silver_row["review_key"],
        "content_hash": silver_row["content_hash"],
        "category_id": silver_row["category_id"],
        "text": text_for_absa_model(text),
        "prediction_set_id": None,
        "event_id": silver_row.get("event_id"),
        "ingest_mode": silver_row.get("ingest_mode") or "backfill",
    }


def absa_request_topic_for_mode(ingest_mode: str) -> str:
    return TOPIC_ABSA_REQUESTS_LIVE if ingest_mode == "live" else TOPIC_ABSA_REQUESTS_BULK


def parse_nullable_price(raw_price: Any) -> Optional[float]:
    """Chuyển đổi trường price (có thể là float, int, string hoặc None) sang float/None an toàn."""
    if raw_price is None:
        return None
    if isinstance(raw_price, (int, float)):
        return round(float(raw_price), 2) if raw_price >= 0 else None
    text = str(raw_price).strip().replace("$", "").replace(",", "")
    if not text or text.lower() in {"none", "null", "nan", "—", "-"}:
        return None
    try:
        val = float(text)
        return round(val, 2) if val >= 0 else None
    except ValueError:
        return None
