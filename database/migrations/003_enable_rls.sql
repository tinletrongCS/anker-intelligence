-- 003_enable_rls.sql — Bật Row Level Security (RLS) cho mọi bảng.
--
-- Vì sao: Supabase mở schema public qua Data API (REST). Bảng không bật RLS thì ai có anon key cũng
-- đọc/ghi được. Migration này không tạo policy nào, nên các role anon/authenticated bị chặn hoàn toàn.
--
-- Không ảnh hưởng tới backend, pg-sink (R1) và Spark JDBC (R2): các thành phần này kết nối bằng user sở hữu bảng
-- (postgres trên Supabase, anker ở máy local), mà chủ bảng mặc định bỏ qua RLS.
--
-- Tạo bảng mới (kể cả bảng tạm stg_* của Spark) thì nhớ bật RLS cho bảng đó.

ALTER TABLE schema_migrations    ENABLE ROW LEVEL SECURITY;
ALTER TABLE dim_category         ENABLE ROW LEVEL SECURITY;
ALTER TABLE dim_product          ENABLE ROW LEVEL SECURITY;
ALTER TABLE dim_aspect           ENABLE ROW LEVEL SECURITY;
ALTER TABLE aspect_applicability ENABLE ROW LEVEL SECURITY;
ALTER TABLE review               ENABLE ROW LEVEL SECURITY;
ALTER TABLE review_revision      ENABLE ROW LEVEL SECURITY;
ALTER TABLE prediction_set       ENABLE ROW LEVEL SECURITY;
ALTER TABLE absa_prediction      ENABLE ROW LEVEL SECURITY;
ALTER TABLE absa_aspect          ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_run         ENABLE ROW LEVEL SECURITY;
ALTER TABLE mart_review_window   ENABLE ROW LEVEL SECURITY;
ALTER TABLE mart_aspect_window   ENABLE ROW LEVEL SECURITY;
ALTER TABLE alert                ENABLE ROW LEVEL SECURITY;
