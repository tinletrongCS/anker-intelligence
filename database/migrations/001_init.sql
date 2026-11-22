-- =============================================================================
-- 001_init.sql — Schema PostgreSQL cho Anker Seller Intelligence (việc W01, Role 4)
--
-- Đây là NGUỒN SỰ THẬT cho tên bảng/cột trong database. R1 (pg-sink) và R2 (Spark/JDBC)
-- ghi trực tiếp vào các bảng này; API (R4) chỉ đọc.
-- Tên field bám theo Handoff: tab 06_Hop_dong_du_lieu và 08_API_Contract.
-- Đổi tên bảng/cột phải báo các role liên quan trước (quy tắc trong tab 00_Bat_dau).
--
-- Yêu cầu PostgreSQL >= 15 (dùng UNIQUE NULLS NOT DISTINCT).
-- Chạy bằng: python -m scripts.init_db   (trong thư mục backend/)
-- =============================================================================

-- ----------------------------------------------------------------------------
-- 1. CATALOG — danh mục ngành hàng, sản phẩm, aspect (taxonomy của R3)
-- ----------------------------------------------------------------------------
CREATE TABLE dim_category (
    category_id   TEXT PRIMARY KEY,                     -- charger | cable | power_bank | earphones
    display_name  TEXT NOT NULL
);

CREATE TABLE dim_product (
    product_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- API trả product_uid = 'p_' + product_id
    product_key   TEXT NOT NULL UNIQUE,                 -- source:shop:item_11 (R1 catalog), dùng để upsert
    category_id   TEXT NOT NULL REFERENCES dim_category (category_id),
    product_name  TEXT NOT NULL,
    sku           TEXT,                                 -- SKU/variant có thể NULL
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_dim_product_category ON dim_product (category_id);

CREATE TABLE dim_aspect (
    aspect_id        TEXT PRIMARY KEY,                  -- thermal_behavior, sound_quality, ...
    display_name     TEXT NOT NULL,
    description      TEXT,
    taxonomy_version TEXT NOT NULL                      -- khớp taxonomy_v1.json của R3 (M02)
);

-- Aspect nào áp dụng cho ngành hàng nào (TRUE/FALSE rõ ràng theo M02)
CREATE TABLE aspect_applicability (
    category_id TEXT NOT NULL REFERENCES dim_category (category_id),
    aspect_id   TEXT NOT NULL REFERENCES dim_aspect (aspect_id),
    applicable  BOOLEAN NOT NULL,
    PRIMARY KEY (category_id, aspect_id)
);

-- ----------------------------------------------------------------------------
-- 2. REVIEW — R1 pg-sink ghi. Chống trùng: review_key (review) + content_hash (revision)
-- ----------------------------------------------------------------------------
CREATE TABLE review (
    review_id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- API trả review_uid = 'rv_' + review_id
    review_key          TEXT NOT NULL UNIQUE,           -- Kafka key, ổn định, KHÔNG chứa username
    product_id          BIGINT NOT NULL REFERENCES dim_product (product_id),
    category_id         TEXT NOT NULL REFERENCES dim_category (category_id),
    review_created_at   TIMESTAMPTZ,                    -- ngày khách đăng; trục thời gian của KPI
    current_revision_id BIGINT,                         -- revision đang hiện hành (FK thêm ở dưới)
    first_ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_review_product ON review (product_id);
CREATE INDEX ix_review_category ON review (category_id);
CREATE INDEX ix_review_created_at ON review (review_created_at);

CREATE TABLE review_revision (
    revision_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    review_id      BIGINT NOT NULL REFERENCES review (review_id) ON DELETE CASCADE,
    content_hash   TEXT NOT NULL,                       -- sha256 của nội dung; cùng key + hash = cùng revision
    "text"         TEXT,                                -- có thể rỗng: vẫn lưu nhưng không gọi AI
    has_text       BOOLEAN GENERATED ALWAYS AS (length(trim(coalesce("text", ''))) > 0) STORED,
    rating         SMALLINT CHECK (rating BETWEEN 1 AND 5),
    fetched_at     TIMESTAMPTZ NOT NULL,                -- lúc collector lấy review
    ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now(),  -- lúc pg-sink ghi vào DB
    ingest_mode    TEXT NOT NULL CHECK (ingest_mode IN ('live', 'backfill')),
    first_event_id TEXT,                                -- chỉ để truy vết log, KHÔNG dùng chống trùng
    CONSTRAINT uq_revision UNIQUE (review_id, content_hash)
);

ALTER TABLE review
    ADD CONSTRAINT fk_review_current_revision
    FOREIGN KEY (current_revision_id) REFERENCES review_revision (revision_id)
    DEFERRABLE INITIALLY DEFERRED;

-- ----------------------------------------------------------------------------
-- 3. ABSA — kết quả AI (R3 sinh, R1 pg-sink ghi)
-- ----------------------------------------------------------------------------
CREATE TABLE prediction_set (
    prediction_set_id TEXT PRIMARY KEY,                 -- vd. qwen2b_prompt_v1 = model + prompt + taxonomy
    model_name        TEXT NOT NULL,
    prompt_version    TEXT NOT NULL,
    taxonomy_version  TEXT NOT NULL,
    is_active         BOOLEAN NOT NULL DEFAULT false,   -- API chỉ đọc kết quả của set đang active
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Tối đa một prediction_set active tại một thời điểm
CREATE UNIQUE INDEX uq_prediction_set_one_active ON prediction_set (is_active) WHERE is_active;

CREATE TABLE absa_prediction (
    prediction_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    revision_id       BIGINT NOT NULL REFERENCES review_revision (revision_id) ON DELETE CASCADE,
    prediction_set_id TEXT NOT NULL REFERENCES prediction_set (prediction_set_id),
    status            TEXT NOT NULL CHECK (status IN ('ok', 'invalid_output', 'model_error')),
    error_message     TEXT,
    predicted_at      TIMESTAMPTZ NOT NULL,             -- lúc model xong (đo inference latency)
    stored_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Một kết quả / revision / version. Gợi ý upsert cho R1:
    --   INSERT ... ON CONFLICT (revision_id, prediction_set_id) DO UPDATE SET ...
    --   WHERE absa_prediction.status <> 'ok';   -- lỗi không được ghi đè kết quả ok
    CONSTRAINT uq_prediction UNIQUE (revision_id, prediction_set_id)
);
CREATE INDEX ix_absa_prediction_set_status ON absa_prediction (prediction_set_id, status);

CREATE TABLE absa_aspect (
    prediction_id     BIGINT NOT NULL REFERENCES absa_prediction (prediction_id) ON DELETE CASCADE,
    aspect_id         TEXT NOT NULL REFERENCES dim_aspect (aspect_id),
    sentiment         TEXT NOT NULL CHECK (sentiment IN ('positive', 'negative', 'neutral', 'mixed')),
    evidence_text     TEXT,
    evidence_grounded BOOLEAN NOT NULL DEFAULT false,   -- validator xác nhận evidence có trong review
    PRIMARY KEY (prediction_id, aspect_id)              -- aspect không có dòng = NOT_MENTIONED
);
CREATE INDEX ix_absa_aspect_filter ON absa_aspect (aspect_id, sentiment);

-- ----------------------------------------------------------------------------
-- 4. GOLD / MART — R2 Spark batch ghi; API chỉ đọc, KHÔNG tự tính lại KPI
-- ----------------------------------------------------------------------------
CREATE TABLE pipeline_run (
    run_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_name    TEXT NOT NULL,                          -- gold_batch | pg_sink | seed_fixture ...
    status      TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    data_as_of  TIMESTAMPTZ,                            -- dữ liệu mới nhất đã được tính vào lần chạy
    rows_in     BIGINT,
    rows_out    BIGINT,
    note        TEXT
);

-- Quy ước cửa sổ thời gian (window_type, window_start):
--   'all'  : toàn bộ dữ liệu, window_start = NULL
--   'week' : tuần bắt đầu thứ Hai theo giờ +07:00, window_start = ngày thứ Hai
--   '28d'  : 28 ngày, window_start = ngày đầu tiên của khoảng
-- Quy ước phạm vi (scope):
--   'all' (category_id, product_id NULL) | 'category' (product_id NULL) | 'product'
-- R2 ghi sẵn dòng cho từng phạm vi, nên API không phải cộng gộp và không chia lại tỷ lệ.

-- KPI cấp review (đề xuất thêm cho màn Overview và Products; cần R2 duyệt)
CREATE TABLE mart_review_window (
    row_id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    window_type        TEXT NOT NULL CHECK (window_type IN ('all', 'week', '28d')),
    window_start       DATE,
    scope              TEXT NOT NULL CHECK (scope IN ('all', 'category', 'product')),
    category_id        TEXT REFERENCES dim_category (category_id),
    product_id         BIGINT REFERENCES dim_product (product_id),
    prediction_set_id  TEXT NOT NULL REFERENCES prediction_set (prediction_set_id),
    review_count       INTEGER NOT NULL,                -- review duy nhất sau chống trùng
    text_review_count  INTEGER NOT NULL,                -- review có text
    predicted_count    INTEGER NOT NULL,                -- review text có ABSA status = ok
    pending_count      INTEGER NOT NULL,
    error_count        INTEGER NOT NULL,                -- invalid_output + model_error
    predicted_coverage DOUBLE PRECISION,                -- predicted / text; NULL khi text_review_count = 0
    data_as_of         TIMESTAMPTZ NOT NULL,
    run_id             BIGINT REFERENCES pipeline_run (run_id),
    CONSTRAINT uq_mart_review_window UNIQUE NULLS NOT DISTINCT
        (window_type, window_start, scope, category_id, product_id, prediction_set_id),
    CONSTRAINT ck_mrw_window CHECK ((window_type = 'all') = (window_start IS NULL)),
    CONSTRAINT ck_mrw_scope CHECK (
        (scope = 'all'      AND category_id IS NULL     AND product_id IS NULL) OR
        (scope = 'category' AND category_id IS NOT NULL AND product_id IS NULL) OR
        (scope = 'product'  AND category_id IS NOT NULL AND product_id IS NOT NULL))
);

-- KPI cấp aspect (bảng mart_aspect_window trong tab 06)
CREATE TABLE mart_aspect_window (
    row_id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    window_type          TEXT NOT NULL CHECK (window_type IN ('all', 'week', '28d')),
    window_start         DATE,
    scope                TEXT NOT NULL CHECK (scope IN ('all', 'category', 'product')),
    category_id          TEXT REFERENCES dim_category (category_id),
    product_id           BIGINT REFERENCES dim_product (product_id),
    aspect_id            TEXT NOT NULL REFERENCES dim_aspect (aspect_id),
    prediction_set_id    TEXT NOT NULL REFERENCES prediction_set (prediction_set_id),
    text_review_count    INTEGER NOT NULL,              -- mẫu số của complaint_prevalence
    mention_count        INTEGER NOT NULL,              -- review (status ok) có nhắc aspect
    negative_count       INTEGER NOT NULL,              -- review chê aspect (quy tắc 'mixed' do R2/R3 chốt)
    negative_rate        DOUBLE PRECISION,              -- negative / mention; NULL khi mention = 0
    complaint_prevalence DOUBLE PRECISION,              -- negative / text_review_count; NULL khi mẫu số = 0
    data_as_of           TIMESTAMPTZ NOT NULL,
    run_id               BIGINT REFERENCES pipeline_run (run_id),
    CONSTRAINT uq_mart_aspect_window UNIQUE NULLS NOT DISTINCT
        (window_type, window_start, scope, category_id, product_id, aspect_id, prediction_set_id),
    CONSTRAINT ck_maw_counts CHECK (negative_count <= mention_count AND mention_count <= text_review_count),
    CONSTRAINT ck_maw_window CHECK ((window_type = 'all') = (window_start IS NULL)),
    CONSTRAINT ck_maw_scope CHECK (
        (scope = 'all'      AND category_id IS NULL     AND product_id IS NULL) OR
        (scope = 'category' AND category_id IS NOT NULL AND product_id IS NULL) OR
        (scope = 'product'  AND category_id IS NOT NULL AND product_id IS NOT NULL))
);

-- Complaint monitor (E05, P1). Không đủ mẫu thì status = 'insufficient_sample', không gắn 'emerging'
CREATE TABLE alert (
    alert_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    window_type       TEXT NOT NULL CHECK (window_type IN ('week', '28d')),
    window_start      DATE NOT NULL,
    scope             TEXT NOT NULL CHECK (scope IN ('category', 'product')),
    category_id       TEXT NOT NULL REFERENCES dim_category (category_id),
    product_id        BIGINT REFERENCES dim_product (product_id),
    aspect_id         TEXT NOT NULL REFERENCES dim_aspect (aspect_id),
    prediction_set_id TEXT NOT NULL REFERENCES prediction_set (prediction_set_id),
    support_n         INTEGER NOT NULL,                 -- số review nhắc aspect trong window
    negative_count    INTEGER NOT NULL,
    negative_rate     DOUBLE PRECISION,
    baseline_rate     DOUBLE PRECISION,                 -- tỷ lệ chê lịch sử để so sánh
    status            TEXT NOT NULL CHECK (status IN ('emerging', 'watch', 'insufficient_sample')),
    reason            TEXT NOT NULL,                    -- lý do bật/không bật cảnh báo
    data_as_of        TIMESTAMPTZ NOT NULL,
    run_id            BIGINT REFERENCES pipeline_run (run_id),
    CONSTRAINT uq_alert UNIQUE NULLS NOT DISTINCT
        (window_type, window_start, scope, category_id, product_id, aspect_id, prediction_set_id)
);

COMMENT ON TABLE review IS 'Review duy nhất theo review_key; nội dung nằm ở revision hiện hành';
COMMENT ON TABLE review_revision IS 'Mỗi nội dung khác nhau (content_hash) của một review là một revision';
COMMENT ON TABLE mart_aspect_window IS 'Gold KPI theo aspect; nguồn số liệu chính thức cho Web';
COMMENT ON TABLE mart_review_window IS 'Gold KPI cấp review (coverage, pending); nguồn cho Overview/Products';
