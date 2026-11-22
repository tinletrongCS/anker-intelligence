# Anker Seller Intelligence

Hệ thống phân tích đánh giá sản phẩm theo khía cạnh (Aspect-Based Sentiment Analysis, ABSA) cho người bán phụ kiện
sạc. Hệ thống thu review, dùng mô hình ngôn ngữ nhỏ để xác định khía cạnh được nhắc tới (tốc độ sạc, nhiệt độ,
độ bền, âm thanh…) và cảm xúc của từng khía cạnh, rồi tổng hợp thành KPI và cảnh báo trên dashboard để người bán
biết sản phẩm nào đang bị phàn nàn, vì lý do gì.

Bài tập lớn môn **CO4033 – Phân tích dữ liệu lớn và Trí tuệ kinh doanh**, học kỳ 261.

| Nhóm sản phẩm | `category_id` |
|---|---|
| Củ sạc | `charger` |
| Cáp sạc | `cable` |
| Pin dự phòng | `power_bank` |
| Tai nghe | `earphones` |

## Mục lục

1. [Kiến trúc](#1-kiến-trúc)
2. [Trạng thái thành phần](#2-trạng-thái-thành-phần)
3. [Cấu trúc repository](#3-cấu-trúc-repository)
4. [Bắt đầu nhanh](#4-bắt-đầu-nhanh)
5. [Phát triển backend](#5-phát-triển-backend)
6. [Kiểm thử](#6-kiểm-thử)
7. [API](#7-api)
8. [Cơ sở dữ liệu](#8-cơ-sở-dữ-liệu)
9. [Hướng dẫn tích hợp cho từng role](#9-hướng-dẫn-tích-hợp-cho-từng-role)
10. [Quy trình làm việc](#10-quy-trình-làm-việc)
11. [CI/CD và triển khai](#11-cicd-và-triển-khai)
12. [Các điểm cần nhóm chốt](#12-các-điểm-cần-nhóm-chốt)
13. [Dữ liệu và liêm chính học thuật](#13-dữ-liệu-và-liêm-chính-học-thuật)

---

## 1. Kiến trúc

```mermaid
flowchart LR
    subgraph R1["R1 · Data Ingestion"]
        COL["Collector / Importer"]
        ROUTER["Router live / backfill"]
        SINK["pg-sink"]
    end
    subgraph KAFKA["Kafka (KRaft)"]
        RAW[["reviews.raw.v1"]]
        LIVE[["absa.requests.live.v1"]]
        BULK[["absa.requests.bulk.v1"]]
        RES[["absa.results.v1"]]
        DLQ[["pipeline.dlq.v1"]]
    end
    subgraph R3["R3 · AI Model"]
        WORKER["AI worker<br/>Qwen ~2B · llama.cpp"]
    end
    subgraph PG["PostgreSQL"]
        OLTP[("review · revision<br/>absa_prediction")]
        GOLD[("Gold mart<br/>mart_* · alert")]
    end
    subgraph R2["R2 · Data Engineering"]
        SPARK["Spark batch<br/>Bronze → Silver → Gold"]
        POLARS["Polars oracle"]
    end
    subgraph R4["R4 · Web App & BI"]
        API["FastAPI /api/v1"]
        WEB["Dashboard<br/>React · ECharts"]
    end

    COL --> RAW --> SINK --> OLTP
    RAW --> ROUTER
    ROUTER --> LIVE --> WORKER
    ROUTER --> BULK --> WORKER
    WORKER --> RES --> SINK
    WORKER -.->|lỗi sau retry| DLQ
    OLTP -->|review + kết quả AI| SPARK --> GOLD
    POLARS -.->|đối chiếu KPI| SPARK
    OLTP --> API
    GOLD --> API --> WEB
```

Nguyên tắc xuyên suốt:

- **Kafka là đường vào duy nhất của dữ liệu.** Web và API chỉ đọc, không có endpoint ghi.
- **KPI chỉ được tính ở một nơi là bảng Gold** do Spark job của R2 tạo, và được đối chiếu với Polars. API và
  dashboard chỉ hiển thị, không tính lại.
- **Chạy lại không đếm trùng.** Mọi bước ghi đều có khóa chống trùng (xem [mục 8](#8-cơ-sở-dữ-liệu)).
- **Review chưa phân tích không bị coi là trung lập.** Trạng thái `pending` hoặc lỗi luôn được hiển thị riêng.

## 2. Trạng thái thành phần

| Thành phần | Role | Thư mục | Trạng thái |
|---|---|---|---|
| Schema PostgreSQL, migration, dữ liệu minh họa | R4 | `database/`, `backend/scripts/` | Đã có |
| REST API (FastAPI) | R4 | `backend/` | Đã có: 9 endpoint, chạy trên dữ liệu minh họa |
| CI/CD (GitHub Actions → Render) | R4 | `.github/` | Đã có |
| Kafka, collector, router, pg-sink | R1 | `ingestion/` *(đề xuất)* | Chưa có |
| Spark Bronze/Silver/Gold, Polars oracle, benchmark | R2 | `spark/` *(đề xuất)* | Chưa có |
| Taxonomy, prompt, AI worker, đánh giá mô hình | R3 | `ai/` *(đề xuất)* | Chưa có |
| Dashboard | R4 | `frontend/` | Chưa có |

Tiến độ chi tiết theo mã việc (D01–D06, E01–E06, M01–M06, W01–W06) được cập nhật ở sheet `01_Tien_do` của file
Handoff.

## 3. Cấu trúc repository

```
.
├── .github/
│   ├── workflows/ci-cd.yml          # kiểm tra mọi PR; deploy Render khi push vào nhánh deploy
│   └── pull_request_template.md
├── database/
│   └── migrations/                  # schema PostgreSQL, áp dụng theo thứ tự tên file
├── backend/
│   ├── main.py                      # khởi tạo app, CORS, router, exception handler
│   ├── database.py                  # engine, session
│   ├── core/                        # cấu hình, mã lỗi, múi giờ, mã định danh, cursor
│   ├── dependencies/                # dependency dùng chung (DB session, prediction set, phân trang)
│   ├── routers/                     # khai báo endpoint
│   ├── services/                    # nghiệp vụ
│   ├── repositories/                # truy vấn SQL
│   ├── models/                      # SQLAlchemy ORM
│   ├── schemas/                     # Pydantic request/response
│   ├── scripts/                     # init_db, seed, dữ liệu minh họa
│   ├── tests/
│   ├── Dockerfile
│   └── requirements*.txt
└── docker-compose.yml               # PostgreSQL + API cho môi trường dev
```

Backend theo kiến trúc phân lớp. Mỗi lớp chỉ gọi lớp ngay dưới nó:

```
routers ─► services ─► repositories ─► models ─► PostgreSQL
```

| Lớp | Trách nhiệm | Không được làm |
|---|---|---|
| `routers` | path, query param, `response_model` | truy vấn DB, xử lý nghiệp vụ |
| `services` | kiểm tra đầu vào, phân trang, ghép `meta`, ném `AppError` | viết SQL |
| `repositories` | `select`, `join`, lọc, sắp xếp | ném lỗi HTTP |
| `models` / `schemas` | mô tả bảng / mô tả JSON | chứa logic |

Endpoint khai báo bằng `def` (không dùng `async def`), vì SQLAlchemy chạy đồng bộ. FastAPI tự đưa endpoint vào
threadpool nên event loop không bị chặn.

## 4. Bắt đầu nhanh

**Yêu cầu:** Docker Desktop, Git. Python 3.12 trở lên nếu muốn chạy backend ngoài Docker.

```bash
docker compose up -d --build
docker compose exec api python -m scripts.seed
```

| Dịch vụ | Địa chỉ |
|---|---|
| Tài liệu API (Swagger) | http://localhost:8000/docs |
| Kiểm tra sức khỏe | http://localhost:8000/api/v1/health |
| PostgreSQL | `localhost:5436`, database `anker_si`, user/password `anker` / `anker` |

Container `api` tự áp dụng các migration còn thiếu mỗi khi khởi động. Lệnh `seed` nạp **dữ liệu minh họa** để
phát triển giao diện khi chưa có dữ liệu thật (xem [mục 13](#13-dữ-liệu-và-liêm-chính-học-thuật)).

| Lệnh Docker | Tác dụng |
|---|---|
| `docker compose logs -f api` | xem log API |
| `docker compose up -d --build api` | build lại API sau khi đổi code |
| `docker compose down` | dừng dịch vụ, giữ dữ liệu |
| `docker compose down -v` | dừng và **xóa toàn bộ dữ liệu** PostgreSQL |

## 5. Phát triển backend

Chạy API trên máy để có hot reload, PostgreSQL vẫn chạy trong Docker:

```powershell
docker compose up -d db
cd backend
python -m venv .venv
.venv\Scripts\Activate.ps1          # macOS/Linux: source .venv/bin/activate
pip install -r requirements-dev.txt
copy .env.example .env               # macOS/Linux: cp .env.example .env
python -m scripts.init_db
python -m scripts.seed
uvicorn main:app --reload
```

### Biến môi trường

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `DATABASE_URL` | `postgresql+psycopg://anker:anker@localhost:5436/anker_si` | Chuỗi kết nối. URL dạng `postgresql://` hoặc `postgres://` (như Render cấp) được tự chuyển sang driver psycopg |
| `CORS_ORIGINS` | `["http://localhost:5173","http://localhost:8501"]` | Danh sách origin của frontend, dạng JSON |
| `DEFAULT_PREDICTION_SET_ID` | *(trống)* | Phiên bản AI dùng khi bảng `prediction_set` chưa có dòng active |
| `DB_ECHO` | `false` | In câu SQL ra log |
| `PORT` | `8000` | Cổng của container. Render tự đặt biến này |
| `TEST_DATABASE_URL` | *(trống)* | Bật chế độ chạy test trên PostgreSQL ([mục 6](#6-kiểm-thử)) |

### Lệnh thường dùng (trong `backend/`)

| Lệnh | Tác dụng |
|---|---|
| `python -m scripts.init_db` | Áp dụng các migration chưa chạy |
| `python -m scripts.init_db --reset` | Xóa schema `public` rồi tạo lại. **Chỉ dùng ở máy dev** |
| `python -m scripts.seed` | Nạp dữ liệu minh họa. Tự từ chối nếu DB đã có review thật |
| `python -m scripts.seed --force` | Xóa dữ liệu nghiệp vụ hiện có rồi nạp lại |
| `uvicorn main:app --reload` | Chạy API |
| `pytest` | Chạy test |
| `ruff check . && ruff format --check .` | Kiểm tra lint và định dạng |

## 6. Kiểm thử

| Chế độ | Lệnh | Phạm vi |
|---|---|---|
| SQLite in-memory | `pytest` | 19 test về API contract và quy tắc nghiệp vụ. Không cần Docker |
| PostgreSQL | đặt `TEST_DATABASE_URL` rồi `pytest` | 19 test trên + 7 test ràng buộc chỉ PostgreSQL có (`UNIQUE NULLS NOT DISTINCT`, CHECK, cột generated, câu upsert của R1) |

Ở chế độ PostgreSQL, mỗi test xóa schema `public` và chạy lại toàn bộ migration. Vì vậy phải dùng **database riêng
cho test**, không dùng `anker_si`:

```powershell
docker compose exec db createdb -U anker anker_si_test     # chỉ cần chạy lần đầu
cd backend
$env:TEST_DATABASE_URL = "postgresql://anker:anker@localhost:5436/anker_si_test"
pytest
```

Một số quy tắc được kiểm tra: review `pending` không có nhãn cảm xúc, tỷ lệ là `null` khi mẫu số bằng 0, nhóm
chưa đủ mẫu không bị gắn cảnh báo, số trên trang sản phẩm khớp danh sách review, phân trang không trùng dòng,
lỗi trả đúng định dạng.

## 7. API

Base URL: `/api/v1`. Mọi endpoint đều là `GET`. Tài liệu đầy đủ và schema JSON có tại `/docs`.

| Ưu tiên | Endpoint | Mục đích | Nguồn dữ liệu |
|---|---|---|---|
| P0 | `/health` | Kiểm tra backend và DB | DB ping |
| P0 | `/overview` | Tổng review, độ phủ AI, phàn nàn nổi bật | Gold |
| P0 | `/aspects/matrix?category_id=` | Tỷ lệ chê theo ngành hàng × khía cạnh | Gold |
| P0 | `/products?category_id=&limit=&cursor=` | Danh sách sản phẩm | `dim_product` + Gold |
| P0 | `/products/{product_uid}/aspects?window=week\|28d` | Khía cạnh của một sản phẩm theo thời gian | Gold |
| P0 | `/reviews?category_id=&product_uid=&aspect_id=&sentiment=&status=&limit=&cursor=` | Tìm review | review + kết quả AI |
| P0 | `/reviews/{review_uid}` | Chi tiết review và bằng chứng cho từng nhãn | review + kết quả AI |
| P1 | `/alerts?category_id=&product_uid=&limit=` | Vấn đề cần theo dõi | `alert` |
| P1 | `/system/freshness` | Mốc cập nhật dữ liệu, số review chờ AI | review + Gold |

### Định dạng response

```json
{
  "data": { "...": "..." },
  "meta": {
    "data_as_of": "2026-11-21T20:30:00+07:00",
    "prediction_set_id": "ps_v1",
    "generated_at": "2026-11-22T10:02:00+07:00"
  }
}
```

- `data_as_of`: mốc dữ liệu mới nhất đã được tính vào Gold. Bằng `null` với endpoint không đọc Gold.
- Danh sách trả `{"items": [...], "next_cursor": "..."}`. Gửi lại `next_cursor` để lấy trang sau; `null` là hết.
- Thời gian luôn theo RFC 3339, múi giờ `+07:00`.

### Mã lỗi

```json
{ "error": { "code": "REVIEW_NOT_FOUND", "message": "Không tìm thấy đánh giá này." }, "meta": { "generated_at": "..." } }
```

| HTTP | `code` | Khi nào |
|---|---|---|
| 404 | `REVIEW_NOT_FOUND`, `PRODUCT_NOT_FOUND` | Mã không tồn tại |
| 422 | `INVALID_PARAMETER`, `INVALID_CURSOR` | Tham số lọc hoặc cursor không hợp lệ |
| 503 | `GOLD_NOT_READY` | Chưa có số liệu Gold cho phiên bản AI đang dùng |
| 503 | `DATABASE_UNAVAILABLE` | Không kết nối được DB |
| 500 | `INTERNAL_ERROR` | Lỗi không lường trước |

### Trạng thái phân tích AI của review (`absa_status`)

| Giá trị | Ý nghĩa |
|---|---|
| `ok` | Đã có nhãn khía cạnh và cảm xúc hợp lệ |
| `pending` | Đã lưu review, chưa có kết quả AI. **Không phải trung lập** |
| `invalid_output` | Mô hình trả sai định dạng sau khi thử lại |
| `model_error` | Mô hình lỗi (timeout, hết bộ nhớ…), chờ thử lại |
| `not_applicable` | Review không có nội dung chữ |

## 8. Cơ sở dữ liệu

Schema nằm trong `database/migrations/` và là **nguồn chuẩn duy nhất** cho tên bảng, tên cột. PostgreSQL 15 trở
lên (môi trường dev và CI dùng bản 16).

```mermaid
erDiagram
    dim_category ||--o{ dim_product : "có"
    dim_product ||--o{ review : "có"
    review ||--o{ review_revision : "các phiên bản"
    review |o--|| review_revision : "current_revision_id"
    review_revision ||--o{ absa_prediction : "1 kết quả / prediction_set"
    prediction_set ||--o{ absa_prediction : "phiên bản AI"
    absa_prediction ||--o{ absa_aspect : "khía cạnh được nhắc"
    dim_aspect ||--o{ absa_aspect : "taxonomy"
    dim_category ||--o{ aspect_applicability : "áp dụng"
    dim_aspect ||--o{ aspect_applicability : "áp dụng"
    pipeline_run ||--o{ mart_review_window : "lần chạy"
    pipeline_run ||--o{ mart_aspect_window : "lần chạy"
    pipeline_run ||--o{ alert : "lần chạy"
```

| Bảng | Bên ghi | Khóa chống trùng |
|---|---|---|
| `dim_category` | migration | `category_id` |
| `dim_product` | R1 (catalog) | `product_key` |
| `review`, `review_revision` | R1 (pg-sink) | `review_key`; `(review_id, content_hash)` |
| `prediction_set`, `dim_aspect`, `aspect_applicability` | R3 | khóa chính |
| `absa_prediction`, `absa_aspect` | R1 (pg-sink, từ `absa.results.v1`) | `(revision_id, prediction_set_id)` |
| `mart_review_window`, `mart_aspect_window`, `alert`, `pipeline_run` | R2 (Spark batch) | `UNIQUE NULLS NOT DISTINCT` theo cửa sổ thời gian và phạm vi |

### Quy ước

**Cửa sổ thời gian và phạm vi của bảng Gold.** R2 ghi sẵn một dòng cho mỗi tổ hợp, nên API chỉ cần lọc:

| Cột | Giá trị |
|---|---|
| `window_type` | `all` (toàn bộ, `window_start = NULL`) · `week` (tuần bắt đầu thứ Hai, giờ +07:00) · `28d` |
| `scope` | `all` · `category` (`product_id = NULL`) · `product` |

**Trạng thái AI** không lưu thành cột mà suy ra từ dữ liệu: revision không có chữ là `not_applicable`; chưa có
kết quả cho `prediction_set` đang active là `pending`; còn lại lấy `status` của kết quả. Khi khách sửa nội dung,
review có revision mới và quay về `pending` cho tới khi được phân tích lại.

**Thời gian** lưu kiểu `TIMESTAMPTZ`. Trục thời gian của KPI là `review_created_at` (ngày khách đăng), không phải
`fetched_at` (ngày thu thập).

**Mã định danh công khai** trên URL là `review_uid` (`rv_001`) và `product_uid` (`p_001`). `review_key` và thông
tin người dùng không bao giờ xuất hiện trên URL.

**Thay đổi schema** luôn là một file migration mới (`003_<mô-tả>.sql`, `004_...`). Không sửa file đã chạy, vì
bảng `schema_migrations` đánh dấu file đó là đã áp dụng nên sẽ không chạy lại.

## 9. Hướng dẫn tích hợp cho từng role

### R1 — ghi review và kết quả AI

Ghi trong một transaction và chỉ commit Kafka offset **sau khi** transaction thành công:

```sql
-- 1. Review: giữ một dòng cho mỗi review_key
INSERT INTO review (review_key, product_id, category_id, review_created_at)
VALUES (...)
ON CONFLICT (review_key) DO UPDATE SET updated_at = now()
RETURNING review_id;

-- 2. Nội dung: chỉ tạo revision khi content_hash mới
INSERT INTO review_revision (review_id, content_hash, "text", rating, fetched_at, ingest_mode, first_event_id)
VALUES (...)
ON CONFLICT (review_id, content_hash) DO NOTHING
RETURNING revision_id;
-- Có revision_id trả về: UPDATE review SET current_revision_id = <revision_id> WHERE review_id = <review_id>;

-- 3. Kết quả AI: lỗi không được ghi đè một kết quả ok
INSERT INTO absa_prediction (revision_id, prediction_set_id, status, error_message, predicted_at)
VALUES (...)
ON CONFLICT (revision_id, prediction_set_id) DO UPDATE
SET status = EXCLUDED.status, error_message = EXCLUDED.error_message, predicted_at = EXCLUDED.predicted_at
WHERE absa_prediction.status <> 'ok';
```

Cột `has_text` do database tự tính, không cần ghi. Các câu trên đã được kiểm tra trên PostgreSQL 16
(`backend/tests/test_postgres_constraints.py`).

### R2 — ghi bảng Gold

- Ghi đủ các tổ hợp `window_type` × `scope` ở [mục 8](#quy-ước) cho `prediction_set` đang active.
- Tỷ lệ có mẫu số bằng 0 thì ghi `NULL`, không ghi `0`.
- `mention_count` và `negative_count` chỉ tính trên review có kết quả `ok`. Review `pending` hoặc lỗi vẫn được tính
  vào `text_review_count`.
- Ghi `data_as_of` và `run_id`, đồng thời thêm một dòng vào `pipeline_run` cho mỗi lần chạy.
- Để chạy lại không đếm trùng: Spark ghi vào bảng tạm (`df.write.jdbc(..., mode="overwrite")`), sau đó trong
  một transaction `DELETE` các dòng cũ của `prediction_set` rồi `INSERT ... SELECT` từ bảng tạm.

### R3 — khai báo phiên bản AI và taxonomy

```sql
-- Chuyển sang phiên bản mới; kết quả của phiên bản cũ được giữ nguyên
BEGIN;
UPDATE prediction_set SET is_active = false WHERE is_active;
INSERT INTO prediction_set (prediction_set_id, model_name, prompt_version, taxonomy_version, is_active)
VALUES ('qwen2b_prompt_v1', '<tên model>', 'prompt_v1', 'taxonomy_v1', true);
COMMIT;
```

Taxonomy được nạp vào `dim_aspect` (danh sách khía cạnh) và `aspect_applicability` (khía cạnh nào áp dụng cho
ngành hàng nào, giá trị `true`/`false`). Tại mỗi thời điểm chỉ có **một** `prediction_set` active, điều này do
database bảo đảm.

## 10. Quy trình làm việc

1. Tạo nhánh từ `main` theo mẫu `r<role>/<mã-việc>-<mô-tả>`, ví dụ `r4/w03-dashboard`, `r1/d04-pg-sink`.
2. Commit theo mẫu `<loại>(<mã việc>): <mô tả>`, ví dụ `feat(W03): màn tổng quan`, `fix(D04): upsert revision`.
3. Mở Pull Request vào `main`, điền đủ template. CI phải xanh trước khi merge.
4. Cập nhật trạng thái và link PR ở sheet `01_Tien_do` của file Handoff.

Quy tắc chung:

- Đổi tên field, Kafka topic hoặc endpoint đã thống nhất ở sheet `06_Hop_dong_du_lieu` và `08_API_Contract` thì
  phải báo các role liên quan **trước khi** sửa code.
- Không commit file `.env`, dữ liệu thô hay file Parquet. Các thư mục này đã được đưa vào `.gitignore`.
- Từ ngày thứ 10 của kế hoạch chỉ sửa lỗi và hoàn thiện demo, không thêm tính năng lớn.

## 11. CI/CD và triển khai

### Kiểm tra tự động

Workflow `.github/workflows/ci-cd.yml` chạy trên mọi Pull Request và mọi push vào `main` hoặc `dev`:

| Job | Nội dung |
|---|---|
| `Backend · lint + test (SQLite)` | `ruff`, toàn bộ test trên SQLite |
| `Backend · migration + test (PostgreSQL 16)` | Chạy migration và seed hai lần (kiểm tra không nhân bản dữ liệu), toàn bộ test trên PostgreSQL |
| `Docker image · build + smoke test` | Build image giống Render, chạy với biến `PORT`, gọi thử các endpoint chính |
| `Frontend · lint + test + build` | Tự bật khi có `frontend/package.json` |

Nên bật branch protection cho `main` để bắt buộc cả 4 check đạt trước khi merge.

### Triển khai lên Render

Khi push vào nhánh deploy (mặc định `main`) và cả 4 check đều đạt, job `Deploy to Render` gọi Deploy Hook. Render
không tự deploy khi có commit mới; chỉ deploy khi CI đã đạt.

| Thành phần trên Render | Cấu hình |
|---|---|
| PostgreSQL | Region Singapore. Gói Free hết hạn sau 30 ngày và không có backup |
| Web Service (backend) | Runtime Docker · Dockerfile Path `backend/Dockerfile` · Docker Build Context `.` · Health Check Path `/api/v1/health` · **Auto-Deploy: Off** |
| Biến môi trường | `DATABASE_URL` = Internal Database URL · `CORS_ORIGINS` = `["https://<frontend>.onrender.com"]` |
| Static Site (frontend) | Root Directory `frontend` · Build `npm ci && npm run build` · Publish `dist` · Rewrite `/*` → `/index.html` |

GitHub repository → **Settings → Secrets and variables → Actions**:

| Tên | Loại | Giá trị |
|---|---|---|
| `RENDER_DEPLOY_HOOK` | Secret | Deploy Hook của Web Service (Render → Settings → Deploy Hook) |
| `RENDER_FRONTEND_HOOK` | Secret | Deploy Hook của Static Site *(khi có frontend)* |
| `DEPLOY_BRANCH` | Variable | Nhánh deploy nếu khác `main`, ví dụ `dev` *(tùy chọn)* |

Deploy Hook có quyền kích hoạt deploy, nên phải giữ bí mật như mật khẩu. Nếu bị lộ, tạo lại hook trên Render. Web
Service gói Free tự ngủ sau 15 phút không có request, request đầu tiên mất khoảng 1 phút để khởi động lại.

## 12. Các điểm cần nhóm chốt

File Handoff chưa quy định chi tiết các điểm dưới đây. Code hiện chọn như sau, chờ R1/R2/R3 xác nhận:

| # | Đề xuất | Lý do |
|---|---|---|
| 1 | Thêm bảng `mart_review_window` bên cạnh `mart_aspect_window` | Màn Tổng quan cần số review và độ phủ AI của cả những review không nhắc khía cạnh nào |
| 2 | Hai cột `scope` và `window_type` trong bảng Gold | R2 tính sẵn từng mức, API không phải cộng gộp hay chia lại tỷ lệ |
| 3 | Bảng `prediction_set` có cờ `is_active` | R3 khai báo phiên bản AI đang dùng mà không phải sửa code backend |
| 4 | Bảng `dim_aspect` và `aspect_applicability` | Lưu taxonomy của R3 ngay trong database |
| 5 | Trả mã `GOLD_NOT_READY` (503) khi chưa có Gold | Không hiển thị số 0 thay cho dữ liệu chưa có |
| 6 | Cảm xúc `mixed` có tính vào `negative_count` hay không | Chưa chốt. Dữ liệu minh họa hiện không tính |

## 13. Dữ liệu và liêm chính học thuật

- Dữ liệu nạp bởi `scripts.seed` (8 sản phẩm, 41 review, nhãn AI và số liệu Gold) là **dữ liệu minh họa viết tay**
  để phát triển và kiểm thử. Không dùng số liệu này trong báo cáo hay khi trình bày kết quả. Khi đang hiển thị dữ
  liệu này, `prediction_set_id` là `ps_seed_v1`.
- Dữ liệu thật phải lấy từ nguồn được phép sử dụng, ghi rõ nguồn và giới hạn. Không đưa dữ liệu cá nhân lên
  repository.
- Mọi phần có sử dụng công cụ AI hỗ trợ phải được khai báo trong chương *Tuyên bố sử dụng công cụ AI* của báo cáo.
