-- =============================================================================
-- Amazon Reviews 2023 - Early Warning & Quality Analytics
-- PostgreSQL Schema Initialization (Data Contract v1.0)
-- =============================================================================

-- Quy ước tên: bronze_* (schema de_lakehouse, chỉ dữ liệu thô + danh mục sản phẩm),
-- silver_* (schema public, dữ liệu đã làm sạch). gold_* nằm trên Neon do R2 sync, không tạo ở đây.
CREATE SCHEMA IF NOT EXISTS de_lakehouse;

-- 0. Bronze raw: review gốc đúng như file nguồn, do bronze_ingest.py ghi cùng lúc đẩy Kafka reviews.raw.v1
CREATE TABLE IF NOT EXISTS de_lakehouse.bronze_raw_reviews (
    raw_hash             CHAR(64) PRIMARY KEY,          -- sha256(payload chuẩn hóa): đẩy lại không nhân bản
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

-- 1. Bronze danh mục sản phẩm (từ data/raw/filtered_products_meta.jsonl)
CREATE TABLE IF NOT EXISTS de_lakehouse.bronze_dim_products (
    parent_asin        VARCHAR(20) PRIMARY KEY,
    title              TEXT NOT NULL,
    raw_store          VARCHAR(128),
    brand_normalized   VARCHAR(32) NOT NULL,
    is_official_store  BOOLEAN NOT NULL DEFAULT TRUE,
    product_category   VARCHAR(64) NOT NULL,
    categories_json    JSONB,
    price              NUMERIC(10, 2),
    has_price          BOOLEAN NOT NULL DEFAULT FALSE,
    average_rating     NUMERIC(3, 2),
    rating_number      INTEGER,
    extracted_at       TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    category_id        VARCHAR(32)
);

CREATE INDEX IF NOT EXISTS idx_dim_products_brand_cat
    ON de_lakehouse.bronze_dim_products (brand_normalized, product_category, is_official_store);

-- 2. Silver: bảng review sạch (Core Silver Table - Idempotent via PK & Unique Key)
CREATE TABLE IF NOT EXISTS silver_fact_cleaned_reviews (
    review_id            VARCHAR(64) PRIMARY KEY,       -- SHA-256(user_id|asin|raw_timestamp_ms)
    event_id             UUID NOT NULL,
    asin                 VARCHAR(20) NOT NULL,
    parent_asin          VARCHAR(20) NOT NULL REFERENCES de_lakehouse.bronze_dim_products(parent_asin),
    user_id              VARCHAR(64) NOT NULL,
    brand_normalized     VARCHAR(32) NOT NULL,
    is_official_store    BOOLEAN NOT NULL DEFAULT TRUE,
    product_category     VARCHAR(64) NOT NULL,
    rating               SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    is_negative_review   BOOLEAN NOT NULL,              -- TRUE khi rating <= 3 (1-3 sao)
    review_title_clean   TEXT NOT NULL DEFAULT '',
    review_text_clean    TEXT NOT NULL DEFAULT '',
    full_text_for_nlp    TEXT NOT NULL DEFAULT '',
    is_empty_text        BOOLEAN NOT NULL DEFAULT FALSE,
    text_char_length     INTEGER NOT NULL DEFAULT 0,
    has_images           BOOLEAN NOT NULL DEFAULT FALSE,
    image_count          SMALLINT NOT NULL DEFAULT 0,
    helpful_vote         INTEGER NOT NULL DEFAULT 0 CHECK (helpful_vote >= 0),
    verified_purchase    BOOLEAN NOT NULL DEFAULT FALSE,
    raw_timestamp_ms     BIGINT NOT NULL,
    review_timestamp_utc TIMESTAMPTZ NOT NULL,
    review_date          DATE NOT NULL,
    ingest_timestamp     TIMESTAMPTZ NOT NULL,
    cleaned_timestamp    TIMESTAMPTZ NOT NULL,
    db_written_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    batch_id             VARCHAR(64) NOT NULL,
    is_test              BOOLEAN NOT NULL DEFAULT FALSE,
    category_id          VARCHAR(32),
    cross_listing_key    VARCHAR(64),

    CONSTRAINT uq_review_natural_key UNIQUE (user_id, asin, raw_timestamp_ms)
);

-- Partial indexes tối ưu cho truy vấn Production (bỏ qua bản ghi test)
CREATE INDEX IF NOT EXISTS idx_reviews_prod_time
    ON silver_fact_cleaned_reviews (parent_asin, review_timestamp_utc)
    WHERE is_test = FALSE;

CREATE INDEX IF NOT EXISTS idx_reviews_brand_cat_time
    ON silver_fact_cleaned_reviews (brand_normalized, product_category, review_date)
    WHERE is_test = FALSE;

CREATE INDEX IF NOT EXISTS idx_reviews_negative_prod
    ON silver_fact_cleaned_reviews (parent_asin, review_date)
    WHERE is_test = FALSE AND is_official_store = TRUE AND is_negative_review = TRUE;

CREATE INDEX IF NOT EXISTS idx_reviews_batch_test
    ON silver_fact_cleaned_reviews (is_test, batch_id);

-- Một review nội dung / user / ngày, kể cả khi đăng trên nhiều parent_asin.
CREATE UNIQUE INDEX IF NOT EXISTS uq_reviews_cross_listing
    ON silver_fact_cleaned_reviews (cross_listing_key)
    WHERE cross_listing_key IS NOT NULL AND is_test = FALSE;

-- 3. View bàn giao — Anker official, đúng 5 category_id taxonomy v2,
-- và bỏ bản trùng (user_id, text, review_date) xuyên listing.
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
                        THEN lower(regexp_replace(r.review_text_clean, '\s+', ' ', 'g'))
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

-- 4. Bảng Audit Dead-Letter (song song với Kafka topic pipeline.dlq.v1)
CREATE TABLE IF NOT EXISTS ops_dead_letter_events (
    dlq_id           UUID PRIMARY KEY,
    event_id         UUID,
    source_topic     VARCHAR(128) NOT NULL,
    source_partition INTEGER,
    source_offset    BIGINT,
    error_code       VARCHAR(64) NOT NULL,
    error_message    TEXT NOT NULL,
    raw_payload      TEXT NOT NULL,
    batch_id         VARCHAR(64),
    is_test          BOOLEAN NOT NULL DEFAULT FALSE,
    failed_at_utc    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dlq_batch_test
    ON ops_dead_letter_events (is_test, batch_id, error_code);

-- 5. View tổng hợp độ trễ Ingestion theo từng batch_id (phục vụ Benchmark & Báo cáo)
CREATE OR REPLACE VIEW vw_ingestion_latency_summary AS
SELECT
    batch_id,
    is_test,
    COUNT(*) AS total_rows,
    MIN(ingest_timestamp) AS first_ingest_utc,
    MAX(db_written_at) AS last_db_write_utc,
    ROUND(AVG(EXTRACT(EPOCH FROM (cleaned_timestamp - ingest_timestamp)) * 1000)::numeric, 2)
        AS avg_cleaning_latency_ms,
    ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (
        ORDER BY EXTRACT(EPOCH FROM (db_written_at - ingest_timestamp)) * 1000
    )::numeric, 2) AS p50_e2e_latency_ms,
    ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (
        ORDER BY EXTRACT(EPOCH FROM (db_written_at - ingest_timestamp)) * 1000
    )::numeric, 2) AS p95_e2e_latency_ms,
    ROUND(PERCENTILE_CONT(0.99) WITHIN GROUP (
        ORDER BY EXTRACT(EPOCH FROM (db_written_at - ingest_timestamp)) * 1000
    )::numeric, 2) AS p99_e2e_latency_ms
FROM silver_fact_cleaned_reviews
GROUP BY batch_id, is_test;
