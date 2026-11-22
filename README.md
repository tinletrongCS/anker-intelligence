# Anker Seller Intelligence — Backend & Database (Role 4)

Khung code cho việc **W01** (PostgreSQL schema + seed) và **W02** (FastAPI theo `08_API_Contract`) trong file
`Handoff CO4033.xlsx`. Kiến trúc layered theo hai repo tham khảo `dadn-server` và `intelligent-system`.

> Toàn bộ dữ liệu seed (sản phẩm, review, nhãn AI, số Gold) là **dữ liệu minh họa** để dev trước khi có dữ liệu
> thật từ R1–R3. Không dùng số liệu này trong báo cáo.

## 1. Cấu trúc thư mục

```
project/
├── .github/workflows/ci-cd.yml # check mọi PR; push vào main thì deploy Render qua hook
├── docs/                       # PLAN_R4.md (việc còn lại), DEPLOY_RENDER.md (nối Render)
├── docker-compose.yml          # postgres (cổng 5436) + api (R1 thêm Kafka vào đây)
├── database/migrations/        # NGUỒN SỰ THẬT của schema; R1/R2 ghi theo các bảng này
│   ├── 001_init.sql
│   └── 002_reference_data.sql
└── backend/
    ├── main.py                 # tạo app, CORS, đăng ký router + exception handler
    ├── database.py             # engine, SessionLocal, get_db
    ├── core/                   # config, mã lỗi, giờ +07:00, uid/cursor
    ├── dependencies/           # DbSession, ActivePredictionSet, Pagination
    ├── routers/                # chỉ khai báo endpoint + tham số, gọi service
    ├── services/               # nghiệp vụ: kiểm tra đầu vào, phân trang, ghép meta, ném AppError
    ├── repositories/           # NƠI DUY NHẤT viết truy vấn SQL
    ├── models/                 # SQLAlchemy ORM (phản chiếu 001_init.sql)
    ├── schemas/                # Pydantic: request/response, khung {data, meta}
    ├── scripts/                # init_db (migration), seed (dữ liệu minh họa + Gold giả lập)
    └── tests/                  # pytest trên SQLite in-memory, không cần Docker
```

## 2. Kiến trúc layered

```
HTTP GET ─► routers/ ─► services/ ─► repositories/ ─► models/ ─► PostgreSQL
              │            │              │
          tham số      nghiệp vụ,     truy vấn SQL
          + schema     mã lỗi, meta   (select/join/filter)
```

| Lớp | Được làm | Không được làm |
|---|---|---|
| `routers` | khai báo path, query param, `response_model` | truy vấn DB, xử lý nghiệp vụ |
| `services` | kiểm tra đầu vào, phân trang, ghép `meta`, ném `AppError` | viết SQL |
| `repositories` | `select()`, join, filter, order | ném lỗi HTTP, biết về JSON response |
| `models` / `schemas` | mô tả bảng / mô tả JSON | logic |

Khác với hai repo tham khảo:

- **Endpoint là `def` thường, không phải `async def`.** SQLAlchemy ở đây chạy đồng bộ. Nếu khai báo `async def`
  mà vẫn gọi DB đồng bộ thì event loop bị chặn. Với `def`, FastAPI tự chạy endpoint trong threadpool.
- **Không gọi `Base.metadata.create_all()` khi khởi động.** Schema do file `.sql` quản lý, vì R1 (psycopg) và
  R2 (Spark JDBC) cũng ghi vào cùng các bảng này.
- **Mọi response có cùng một khung** `{"data": ..., "meta": {data_as_of, prediction_set_id, generated_at}}`.
  Mọi lỗi có dạng `{"error": {code, message}, "meta": {generated_at}}`, đúng 08_API_Contract.
- **Không có auth.** Dashboard chỉ đọc và chạy local để demo. Nếu cần thì thêm vào `dependencies/` như repo tham khảo.

## 3. Chạy

### Cách 1 — Docker (một lệnh cho cả nhóm)

```bash
cd project
docker compose up -d --build
docker compose exec api python -m scripts.seed
```

Mở http://localhost:8000/docs để thử API. Container `api` tự chạy migration mỗi lần khởi động.

### Cách 2 — Chạy API trên máy, chỉ Postgres trong Docker

```powershell
cd project
docker compose up -d db
cd backend
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
copy .env.example .env
python -m scripts.init_db
python -m scripts.seed
uvicorn main:app --reload
```

### Test (không cần Docker)

```powershell
cd project\backend
pytest
```

19 test kiểm tra contract và các quy tắc trong Handoff (pending không thành neutral, rate NULL khi mẫu số 0,
chưa đủ mẫu thì không gắn cảnh báo, số trên Products khớp danh sách review, phân trang không trùng…).

**Chạy trên PostgreSQL thật** (CI cũng dùng chế độ này). Thêm 7 test cho các ràng buộc chỉ PostgreSQL có:
`UNIQUE NULLS NOT DISTINCT` của Gold, CHECK constraint, cột `has_text` generated, upsert của R1. Mỗi test xóa
schema `public` rồi chạy lại migration, nên phải dùng **DB riêng cho test**, không dùng `anker_si`:

```powershell
docker compose exec db createdb -U anker anker_si_test   # chỉ cần chạy lần đầu
$env:TEST_DATABASE_URL = "postgresql://anker:anker@localhost:5436/anker_si_test"
pytest
```

Lint: `ruff check . && ruff format --check .`

### CI/CD

`.github/workflows/ci-cd.yml` chạy trên mỗi PR vào `main`/`dev` gồm 4 job:

- lint + test SQLite;
- migration + test trên PostgreSQL 16;
- build Docker + smoke test giống Render;
- frontend (tự bật khi có `frontend/package.json`).

Khi push vào `main` và cả 4 job đều xanh, workflow gọi Render Deploy Hook.
Cách nối Render: [docs/DEPLOY_RENDER.md](docs/DEPLOY_RENDER.md).
Kế hoạch chi tiết cho phần còn lại (frontend, đối soát, demo): [docs/PLAN_R4.md](docs/PLAN_R4.md).

Lệnh hữu ích:

| Lệnh | Tác dụng |
|---|---|
| `python -m scripts.init_db --reset` | xóa schema `public` rồi tạo lại (chỉ dùng ở máy dev) |
| `python -m scripts.seed --force` | xóa dữ liệu nghiệp vụ hiện có rồi seed lại |

## 4. API (khớp 08_API_Contract)

| Ưu tiên | Endpoint | Nguồn dữ liệu |
|---|---|---|
| P0 | `GET /api/v1/health` | DB ping |
| P0 | `GET /api/v1/overview` | `mart_review_window` + `mart_aspect_window` (window `all`, scope `all`) |
| P0 | `GET /api/v1/aspects/matrix?category_id=` | `mart_aspect_window` (scope `category`) |
| P0 | `GET /api/v1/products?category_id=&limit=&cursor=` | `dim_product` + `mart_review_window` (scope `product`) |
| P0 | `GET /api/v1/products/{product_uid}/aspects?window=week\|28d` | `mart_aspect_window` (scope `product`) |
| P0 | `GET /api/v1/reviews?category_id=&product_uid=&aspect_id=&sentiment=&status=&limit=&cursor=` | `review` + revision hiện hành + ABSA |
| P0 | `GET /api/v1/reviews/{review_uid}` | như trên, kèm evidence |
| P1 | `GET /api/v1/alerts?category_id=&product_uid=&limit=` | `alert` |
| P1 | `GET /api/v1/system/freshness` | `review_revision`, `mart_review_window` |

Mã lỗi: `INVALID_PARAMETER`, `INVALID_CURSOR` (422) · `REVIEW_NOT_FOUND`, `PRODUCT_NOT_FOUND` (404) ·
`GOLD_NOT_READY`, `DATABASE_UNAVAILABLE` (503) · `INTERNAL_ERROR` (500).

## 5. Database

```mermaid
erDiagram
    dim_category ||--o{ dim_product : "có"
    dim_product ||--o{ review : "có"
    review ||--o{ review_revision : "các phiên bản"
    review |o--|| review_revision : "current_revision_id"
    review_revision ||--o{ absa_prediction : "1 kết quả / prediction_set"
    prediction_set ||--o{ absa_prediction : "phiên bản AI"
    absa_prediction ||--o{ absa_aspect : "aspect được nhắc"
    dim_aspect ||--o{ absa_aspect : "taxonomy"
    dim_category ||--o{ aspect_applicability : "áp dụng"
    dim_aspect ||--o{ aspect_applicability : "áp dụng"
    pipeline_run ||--o{ mart_review_window : "lần chạy"
    pipeline_run ||--o{ mart_aspect_window : "lần chạy"
    pipeline_run ||--o{ alert : "lần chạy"
```

| Bảng | Ai ghi | Khóa chống trùng |
|---|---|---|
| `dim_product` | R1 (catalog) | `product_key` |
| `review`, `review_revision` | R1 pg-sink | `review_key`; `(review_id, content_hash)` |
| `prediction_set`, `dim_aspect`, `aspect_applicability` | R3 | khóa chính |
| `absa_prediction`, `absa_aspect` | R1 pg-sink (từ `absa.results.v1`) | `(revision_id, prediction_set_id)` |
| `mart_review_window`, `mart_aspect_window`, `alert`, `pipeline_run` | R2 Spark batch | `UNIQUE NULLS NOT DISTINCT` theo window + scope |

Quy tắc đã được code hóa:

- `absa_status` suy ra từ dữ liệu: text rỗng → `not_applicable`; chưa có kết quả cho prediction set active →
  `pending`; còn lại lấy status của kết quả. Review sửa nội dung có revision mới, nên quay về `pending`.
- API không tự tính KPI. Rate lấy nguyên từ Gold; mẫu số bằng 0 thì là `null`, không ghi `0`.
- Thời gian lưu dạng `TIMESTAMPTZ`, API luôn trả RFC3339 có `+07:00`.
- URL dùng `review_uid` (`rv_001`) và `product_uid` (`p_001`), không lộ `review_key`.

Gợi ý ghi cho **R1** (pg-sink), dùng transaction rồi mới commit Kafka offset:

```sql
INSERT INTO review (review_key, product_id, category_id, review_created_at)
VALUES (...) ON CONFLICT (review_key) DO UPDATE SET updated_at = now()
RETURNING review_id;

INSERT INTO review_revision (review_id, content_hash, "text", rating, fetched_at, ingest_mode, first_event_id)
VALUES (...) ON CONFLICT (review_id, content_hash) DO NOTHING
RETURNING revision_id;            -- chỉ trả về dòng khi đây là nội dung mới
-- có revision mới: UPDATE review SET current_revision_id = <revision_id> WHERE review_id = <review_id>;

-- kết quả AI từ absa.results.v1: lỗi không được ghi đè kết quả ok
INSERT INTO absa_prediction (revision_id, prediction_set_id, status, error_message, predicted_at)
VALUES (...) ON CONFLICT (revision_id, prediction_set_id) DO UPDATE
SET status = EXCLUDED.status, error_message = EXCLUDED.error_message, predicted_at = EXCLUDED.predicted_at
WHERE absa_prediction.status <> 'ok';
```

Các câu SQL trên đã được kiểm tra trên PostgreSQL 16 trong `tests/test_postgres_constraints.py`.

Gợi ý cho **R2**: Spark ghi vào bảng tạm (`df.write.jdbc(..., mode="overwrite")` lên `stg_mart_aspect_window`),
rồi chạy một transaction `DELETE` các dòng cũ của prediction set + `INSERT ... SELECT` từ bảng tạm, để chạy lại
nhiều lần không đếm trùng (E04).

## 6. Điểm ĐỀ XUẤT cần cả nhóm duyệt

Handoff chưa quy định chi tiết các điểm dưới đây. Khung code đang chọn như sau, cần chốt cùng R1/R2/R3 trước cuối Ngày 2:

1. Thêm bảng **`mart_review_window`** (tab 06 chỉ có `mart_aspect_window`). Overview cần `review_count`,
   `predicted_coverage` cho cả review không nhắc aspect nào, nên không lấy được từ bảng aspect.
2. Cột **`scope`** (`all` / `category` / `product`) và **`window_type`** (`all` / `week` / `28d`) trong mart.
   R2 ghi sẵn từng mức, API chỉ lọc. Tuần bắt đầu thứ Hai theo giờ +07:00.
3. Bảng **`prediction_set`** có cờ `is_active` để R3 khai báo phiên bản AI đang dùng.
4. Bảng **`dim_aspect`** + **`aspect_applicability`** để chứa taxonomy của R3 (M02).
5. Mã lỗi **`GOLD_NOT_READY` (503)** khi chưa có Gold. Không trả số 0 giả.
6. Quy tắc đếm `mixed` vào `negative_count` hay không. Gold giả lập hiện **chưa** đếm `mixed`.

## 7. Việc tiếp theo của R4

Chi tiết từng task (file cần tạo, cách làm, tiêu chí hoàn thành, số liệu mong đợi trên seed) nằm trong
[docs/PLAN_R4.md](docs/PLAN_R4.md):

- B1–B4: backend chạy bằng SQLite cho dev, endpoint taxonomy, script đối soát, benchmark;
- F1–F8: frontend React/TS/ECharts và deploy;
- W4: nối dữ liệu thật;
- D1: tài liệu demo.
