# Anker Seller Intelligence
<img width="1899" height="905" alt="img1" src="https://github.com/user-attachments/assets/c36f26f4-5904-4dab-9c03-ed523bb7d05a" />

Hệ thống phân tích đánh giá sản phẩm theo khía cạnh (Aspect-Based Sentiment Analysis, ABSA) cho người bán phụ kiện
sạc. Hệ thống thu review, dùng mô hình ngôn ngữ nhỏ để xác định khía cạnh được nhắc tới (tốc độ sạc, nhiệt độ,
độ bền, độ vừa của ốp…) và cảm xúc của từng khía cạnh, rồi tổng hợp thành KPI và cảnh báo trên dashboard để người bán
biết sản phẩm nào đang bị phàn nàn, vì lý do gì.

<img width="1889" height="904" alt="danh gia" src="https://github.com/user-attachments/assets/87d1106f-d282-4b2c-be8a-795640e8bfb1" />

Bài tập lớn môn **CO4033 – Phân tích dữ liệu lớn và Trí tuệ kinh doanh**, học kỳ 261.

| Nhóm sản phẩm | `category_id` |
|---|---|
| Sạc có dây | `wired_charger` |
| Sạc không dây | `wireless_charger` |
| Cáp sạc | `cable` |
| Pin dự phòng | `power_bank` |
| Ốp điện thoại | `phone_case` |

**Phạm vi BI:** chỉ sản phẩm Anker thuộc 5 ngành trong [taxonomy AI v2](docs/taxonomy_v2.json).
DI cần bàn giao ánh xạ theo `parent_asin`: phân biệt sạc có dây và không dây trong dữ liệu nguồn,
và xác minh đúng ốp điện thoại trong nhóm `ACCESSORY_CASE`. Tai nghe và hub/dock nằm ngoài phạm vi.
DE dùng cùng ánh xạ trước khi tính Gold, kể cả dòng tổng `scope=all`. Tổng review của batch cần được
đối soát lại sau phân loại. Migration [004_taxonomy_v2.sql](database/migrations/004_taxonomy_v2.sql) nạp 5 ngành,
22 khía cạnh và 49 cặp áp dụng. DEV dùng cùng danh mục cho API, bộ lọc và dữ liệu demo.

<img width="1556" height="777" alt="taxonomy" src="https://github.com/user-attachments/assets/a6a8f76c-c557-40f6-9e69-567538068c50" />

**Chốt bàn giao DEV.** DI gửi bảng `parent_asin → category_id` cho sản phẩm Anker. AI trả
`aspect_id` hợp lệ theo ngành, cảm xúc và trích đoạn bằng chứng, gắn `taxonomy_v2` cho prediction set.
DE tính lại Gold và đối soát tổng theo cùng phạm vi trước khi kích hoạt bộ kết quả v2. Các sản phẩm
mang mã cũ `charger` cần ánh xạ từ DI trước khi cập nhật cả sản phẩm và review.
API trả `GOLD_NOT_READY` cho trang tổng quan khi chưa có Gold của prediction set v2 đang dùng.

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

<img width="2560" height="1491" alt="kien truc he thong" src="https://github.com/user-attachments/assets/7eac3f76-98fa-4ee4-96cb-1c28954a2350" />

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

- **Review mới và kết quả AI vào database qua Kafka.** Riêng dữ liệu lịch sử (bộ CSV) do R2 nạp thẳng bằng script
  ([mục 9](#r2--nạp-dữ-liệu-thật-và-gold-lên-supabase)). Web và API chỉ đọc, không có endpoint ghi.
- **KPI chỉ được tính ở một nơi là bảng Gold** do R2 tạo. Hiện tại Gold do `sync_silver_to_public_gold.py` tạo
  bằng SQL, chưa phải Spark ([mục 12](#12-các-điểm-cần-nhóm-chốt), dòng 8). API và dashboard chỉ hiển thị, không
  tính lại.
- **Chạy lại không đếm trùng.** Mọi bước ghi đều có khóa chống trùng (xem [mục 8](#8-cơ-sở-dữ-liệu)).
- **Review chưa phân tích không bị coi là trung lập.** Trạng thái `pending` hoặc lỗi luôn được hiển thị riêng.

## 2. Trạng thái thành phần

| Thành phần | Role | Thư mục | Trạng thái |
|---|---|---|---|
| Schema PostgreSQL, migration, dữ liệu minh họa | R4 | `database/`, `backend/scripts/` | Đã có |
| REST API (FastAPI) | R4 | `backend/` | Đã có: 12 endpoint, chạy trên dữ liệu thật (157 nghìn review), đối soát T07 khớp |
| CI/CD (GitHub Actions → Render) | R4 | `.github/` | Đã có |
| Kafka, collector, router, pg-sink | R1 | `ingestion/` *(đề xuất)* | Chưa có |
| Bronze/Silver/Gold, Polars oracle, benchmark | R2 | `data_engineer/` | Đã có E01–E06 và bước sync Silver → `public`/Gold. Đã diễn tập trên dữ liệu thật, đối soát khớp |
| Taxonomy, prompt, AI worker, đánh giá mô hình | R3 | `ai_model/` | Đã có core AI và benchmark (Qwen3.5-2B, taxonomy_v2). Chưa có adapter Kafka, PG sink do R1 làm |
| Dashboard (React + ECharts, phong cách Metabase) | R4 | `frontend/` | Đã có: 8 trang, chạy trên dữ liệu thật. Màn khía cạnh, cảnh báo chờ kết quả AI |

Tiến độ chi tiết theo mã việc (D01–D06, E01–E06, M01–M06, W01–W06) được cập nhật ở sheet `01_Tien_do` của file
Handoff.

## 3. Cấu trúc repository

```
.
├── .github/
│   ├── workflows/ci-cd.yml          # kiểm tra mọi PR; deploy Render khi push vào nhánh deploy
│   ├── rulesets/protect-main.json   # ruleset chặn merge khi CI chưa đạt (import vào GitHub)
│   └── pull_request_template.md
├── scripts/
│   └── setup_env.py                 # tạo .env từ .env.example (không ghi đè .env đã có)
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
├── frontend/                        # dashboard React + TypeScript + ECharts (xem mục 5b)
│   ├── src/api/                     # gọi API, kiểu dữ liệu, hook useApi có cache
│   ├── src/charts/                  # wrapper ECharts và các mẫu biểu đồ
│   ├── src/components/              # khung ứng dụng, thẻ dashboard, bảng, bộ lọc, nhãn
│   ├── src/pages/                   # các trang
│   ├── src/lib/                     # định dạng số, taxonomy, tô màu, tô sáng bằng chứng
│   ├── src/styles/                  # token màu và CSS
│   └── tests/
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
python scripts/setup_env.py          # tạo backend/.env từ .env.example nếu chưa có
docker compose up -d db
cd backend
python -m venv .venv
.venv\Scripts\Activate.ps1          # macOS/Linux: source .venv/bin/activate
pip install -r requirements-dev.txt
python -m scripts.init_db
python -m scripts.seed
uvicorn main:app --reload
```

### Biến môi trường

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `DATABASE_URL` | `postgresql+psycopg://anker:anker@localhost:5436/anker_si` | Chuỗi kết nối. Dùng DB chung trên Supabase thì xem [mục 8](#môi-trường-database). URL dạng `postgresql://` hoặc `postgres://` được tự chuyển sang driver psycopg |
| `CORS_ORIGINS` | `localhost` cổng 5173, 5174, 4173, 8501 | Danh sách origin của frontend, dạng JSON. Trên Render đặt URL thật của frontend |
| `DEFAULT_PREDICTION_SET_ID` | *(trống)* | Phiên bản AI dùng khi bảng `prediction_set` chưa có dòng active |
| `DB_ECHO` | `false` | In câu SQL ra log |
| `PORT` | `8000` | Cổng của container. Render tự đặt biến này |
| `TEST_DATABASE_URL` | *(trống)* | Bật chế độ chạy test trên PostgreSQL ([mục 6](#6-kiểm-thử)) |

### Lệnh thường dùng (trong `backend/`)

| Lệnh | Tác dụng |
|---|---|
| `python -m scripts.init_db` | Áp dụng các migration chưa chạy |
| `python -m scripts.init_db --reset` | Xóa schema `public` rồi tạo lại. Bị chặn với DB không phải local |
| `python -m scripts.seed` | Nạp lại dữ liệu minh họa. Từ chối nếu DB đã có dữ liệu của R1–R3 |
| `python -m scripts.seed --clear` | Chỉ xóa dữ liệu minh họa, giữ nguyên dữ liệu thật |
| `python -m scripts.seed --force` | Xóa toàn bộ dữ liệu nghiệp vụ rồi nạp lại. Bị chặn với DB không phải local |
| `python -m scripts.prediction_set list` | Xem các phiên bản AI, set nào đang active, số kết quả AI và số dòng Gold của từng set |
| `python -m scripts.prediction_set register ... --activate` | Đăng ký và bật phiên bản AI mới ([mục 9, R3](#r3--khai-báo-phiên-bản-ai-và-taxonomy)) |
| `uvicorn main:app --reload` | Chạy API |
| `pytest` | Chạy test |
| `ruff check . && ruff format --check .` | Kiểm tra lint và định dạng |

### 5b. Phát triển frontend

Dashboard viết bằng React 19 + TypeScript + ECharts, build bằng Vite. Giao diện theo phong cách Metabase:
- thanh trên cùng có breadcrumb và ô tìm kiếm (`Ctrl K`), sidebar trắng;
- dashboard gồm các thẻ biểu đồ, có tab và bộ lọc lưu trên URL;
- bảng có sắp xếp và tô màu theo giá trị, mỗi thẻ biểu đồ có nút chuyển sang dạng bảng;
- trang chi tiết bản ghi dạng "object detail".

Màu sắc lấy theo bảng màu mã nguồn mở của Metabase (`src/styles/tokens.css`). Code được viết riêng, không sao chép
mã nguồn hay logo của Metabase.

```powershell
cd frontend
npm ci
copy .env.example .env      # VITE_API_BASE_URL trỏ tới backend, mặc định http://localhost:8000/api/v1
npm run dev                 # http://localhost:5173
```

| Lệnh | Tác dụng |
|---|---|
| `npm run dev` | Chạy dev server |
| `npm test` | Test các hàm định dạng, tô sáng bằng chứng, tô màu cảnh báo (`node --test`) |
| `npm run build` | Kiểm tra kiểu TypeScript và build ra `dist/` |

| Trang | Đường dẫn | Nội dung |
|---|---|---|
| Trang chủ | `/` | Lối tắt và số liệu chính |
| Tổng quan đánh giá | `/dashboard` | 3 tab Tổng quan · Khía cạnh · Xu hướng; lọc theo nhóm sản phẩm và kỳ |
| Sản phẩm | `/products` | Bảng sản phẩm, tìm theo tên |
| Dashboard sản phẩm | `/products/:uid` | Tỷ lệ chê theo kỳ, lượt chê kỳ gần nhất, đánh giá gần đây |
| Đánh giá khách hàng | `/reviews` | Lọc theo nhóm, sản phẩm, khía cạnh, cảm xúc, trạng thái AI; tô sáng bằng chứng |
| Chi tiết đánh giá | `/reviews/:uid` | Nội dung, nhãn AI và bằng chứng |
| Việc cần làm | `/alerts` | Chuyển giữa bảng theo sản phẩm và danh mục; mặc định kỳ 28 ngày, ẩn chưa đủ mẫu; ưu tiên phản ánh an toàn |
| Danh mục & tình trạng | `/data` | Mốc cập nhật, taxonomy |

Chuông góc dưới trái hiển thị số mục cần chú ý trong kỳ 28 ngày và xem nhanh 6 mục ưu tiên.
Thông báo nổi xuất hiện khi số lượng hoặc các mục ưu tiên thay đổi; trình duyệt nhớ kết quả đã nhắc
để tránh lặp khi xuất bản lại Gold. Chuông dùng một request GET riêng, kiểm tra mỗi 60 giây khi tab hiển thị.
Đây là thông báo trong ứng dụng, chỉ hoạt động khi web đang mở, không ghi dữ liệu vào database.

Quy tắc khi sửa frontend:
- Chỉ hiển thị số API trả về, không tự tính lại KPI.
- Đánh giá `pending` hay bị lỗi không bao giờ hiện là "Trung lập".
- Tỷ lệ `null` hiện "—" kèm số mẫu N.
- Mục "Chưa đủ mẫu" không tô màu cảnh báo.

## 6. Kiểm thử

| Chế độ | Lệnh | Phạm vi |
|---|---|---|
| SQLite in-memory | `pytest` | 41 test về API contract, endpoint dashboard, quy tắc nghiệp vụ, an toàn dữ liệu seed và script đối soát. Không cần Docker |
| PostgreSQL | đặt `TEST_DATABASE_URL` rồi `pytest` | 41 test trên + 7 test ràng buộc chỉ PostgreSQL có (`UNIQUE NULLS NOT DISTINCT`, CHECK, cột generated, câu upsert của R1) |
| Frontend | `npm test` trong `frontend/` | 10 test hàm định dạng và hiển thị |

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

### Đối soát UI = API = Gold (T07)

`scripts/check_consistency.py` gọi API qua HTTP và đọc thẳng bảng Gold bằng SQL thuần, không dùng code của backend.
Script so từng số dashboard hiển thị với database và **chỉ đọc**, không ghi gì. Các mục được so:

- API và script có đọc cùng một database không;
- prediction set đang dùng;
- Tổng quan, toàn bộ và theo từng nhóm sản phẩm;
- khía cạnh bị chê nhiều nhất;
- ma trận nhóm × khía cạnh;
- sản phẩm;
- xu hướng theo tuần và 28 ngày;
- cảnh báo;
- nhãn AI và bằng chứng của các review lấy mẫu (bằng chứng phải nằm trong nội dung review);
- review đang chờ AI không có nhãn.

```powershell
cd backend
# DATABASE_URL (trong .env) và --base-url phải trỏ tới CÙNG một database
python -m scripts.check_consistency --base-url https://anker-intelligence-sa.onrender.com/api/v1 --out ../evidence/t07_consistency.md
```

Mã thoát: `0` là khớp toàn bộ, `1` là có chỗ lệch hoặc API trả lỗi, `2` là không gọi được API. File Markdown xuất ra
dùng làm minh chứng T07 trong sheet `01_Tien_do` và trong báo cáo. Phần "Thông tin thêm" của báo cáo (Gold cũ hơn
dữ liệu thô, số review chờ AI thay đổi sau lần chạy Gold) chỉ để nhắc chạy lại job Gold, không tính là lỗi.

## 7. API

Base URL: `/api/v1`. Mọi endpoint đều là `GET`. Tài liệu đầy đủ và schema JSON có tại `/docs`.

| Ưu tiên | Endpoint | Mục đích | Nguồn dữ liệu |
|---|---|---|---|
| P0 | `/health` | Kiểm tra backend và DB | DB ping |
| P0 | `/overview?category_id=` | Tổng review, độ phủ AI, số review chờ / lỗi AI, phàn nàn nổi bật | Gold |
| P0 | `/aspects/matrix?category_id=` | Tỷ lệ chê theo ngành hàng × khía cạnh | Gold |
| P0 | `/products?category_id=&limit=&cursor=` | Danh sách sản phẩm | `dim_product` + Gold |
| P0 | `/products/{product_uid}/aspects?window=week\|28d` | Khía cạnh của một sản phẩm theo thời gian | Gold |
| P0 | `/reviews?category_id=&product_uid=&aspect_id=&sentiment=&status=&limit=&cursor=` | Tìm review | review + kết quả AI |
| P0 | `/reviews/{review_uid}` | Chi tiết review và bằng chứng cho từng nhãn | review + kết quả AI |
| P1 | `/alerts?scope=&category_id=&product_uid=&status=&exclude_status=&window=&sort=&direction=&limit=&cursor=` | Việc cần làm; lọc `scope=category` hoặc `product` trước khi phân trang; trả tên sản phẩm, `priority`, `excess_negatives`, `total_count`, `status_counts`, `priority_counts` | `alert` |
| P1 | `/system/freshness` | Mốc cập nhật dữ liệu, số review chờ AI | review + Gold |
| Bổ sung | `/trends/reviews?category_id=&window=week\|28d` | Số review và độ phủ AI theo kỳ | Gold |
| Bổ sung | `/trends/aspects?category_id=&aspect_id=&window=week\|28d` | Lượt nhắc, lượt chê, tỷ lệ chê theo kỳ | Gold |
| Bổ sung | `/taxonomy` | Tên hiển thị của ngành hàng, khía cạnh và khía cạnh áp dụng | `dim_*` |

Các dòng "Bổ sung" và các field mới (`category_id`, `pending_count`, `error_count` trong `/overview`;
`product_name`, `category_id` trong `/products/{uid}/aspects`) chỉ thêm vào, không đổi field cũ. Cần báo R1–R3 để
cập nhật sheet `08_API_Contract`.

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

Trang Việc cần làm gọi `/alerts?scope=product&window=28d&exclude_status=insufficient_sample&limit=100`
và một request tương tự với `scope=category`. Mặc định sắp xếp `urgent` → `act` → `watch` → `insufficient`,
sau đó theo số đánh giá tiêu cực vượt mức nền giảm dần. Phản ánh an toàn có thể mang mức `urgent` dù ít mẫu,
theo trạng thái Gold đã ghi. API chỉ suy ra mức hiển thị, không tính lại trạng thái hay sửa dữ liệu Gold.
`status_counts` và `priority_counts` thống kê theo nhóm/kỳ/phạm vi trước hai bộ lọc trạng thái,
còn `total_count` là tổng số dòng sau các bộ lọc.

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

### Môi trường database

| Môi trường | Ở đâu | Dùng cho |
|---|---|---|
| Local | PostgreSQL trong `docker-compose` (`localhost:5436`) | Mỗi người tự dev và thử nghiệm, xóa tạo lại thoải mái |
| CI | PostgreSQL 16 trong GitHub Actions | Kiểm tra migration và test trên mỗi PR |
| Dùng chung | **Supabase** (region Singapore) | Dữ liệu thật của cả nhóm: R2 nạp review và Gold, R1 ghi kết quả AI, Render đọc để demo |

**Kết nối tới Supabase.** Vào Supabase → **Connect** → chọn chuỗi **Session pooler** (cổng `5432`), dạng:

```
postgresql://postgres.<project-ref>:<password>@aws-<n>-ap-southeast-1.pooler.supabase.com:5432/postgres?sslmode=require
```

`aws-<n>` lấy đúng như trong mục Connect (ví dụ `aws-1`). Thêm `?sslmode=require` vào cuối để bắt buộc kết nối
mã hóa.

- Không dùng *Direct connection* (`db.<ref>.supabase.co`), vì kết nối này mặc định chỉ có IPv6 nên Render và
  nhiều mạng không kết nối được.
- Không dùng cổng `6543` (transaction mode), vì chế độ này không hỗ trợ prepared statement mà psycopg tự dùng.
- Đặt chuỗi vào `backend/.env` (hoặc biến môi trường) và chia sẻ trong nhóm qua kênh riêng, không commit.
  Mật khẩu có ký tự `@ : / ? #` thì phải URL-encode.
- Script của R2 (`data_engineer/src/*.py`) nhận chuỗi này qua biến `POSTGRES_DSN`.

**Trạng thái (26/11):** DB chung đã chạy migration `001`–`004` (PostgreSQL 17). Prediction set
`qwen35_2b_prompt_v1_taxonomy_v2` đã được đăng ký và đang active. Đã nạp dữ liệu thật bằng script sync
([mục 9](#r2--nạp-dữ-liệu-thật-và-gold-lên-supabase)): 273 sản phẩm, 157.377 review và Gold (`pipeline_run` số 5).
Đối soát T07 trên Render khớp toàn bộ (`evidence/t07_consistency.md`). Chưa có kết quả AI, nên mọi review đang chờ AI
và các màn khía cạnh, cảnh báo còn trống. Database dùng khoảng 180 MB trên 500 MB.
Migration mới được áp dụng khi chạy `python -m scripts.init_db` với `backend/.env` trỏ tới Supabase. Container trên
Render cũng tự chạy lệnh này mỗi lần khởi động.

**Quy tắc với DB dùng chung:**

- Dữ liệu chỉ vào qua script của từng role, schema chỉ đổi qua migration. **Không** chép bảng từ DB khác bằng công
  cụ (DBeaver, pgAdmin...) và **không** gỡ ràng buộc hay index. Ngày 26/11 đã có một lần gỡ 22 ràng buộc để chép
  Gold từ máy local lên, khiến script sync của R2 lỗi và Gold có thể bị ghi trùng. Lần đó đã khôi phục.
- `init_db --reset` và `seed --force` bị chặn khi trỏ tới DB không phải local.
- Không nạp dữ liệu minh họa lên DB chung nữa: `python -m scripts.seed` tự từ chối vì đã có prediction set thật.
  Muốn xem giao diện với dữ liệu minh họa thì dùng DB local.
- Mọi bảng đều bật Row Level Security (migration `003`), nên Data API của Supabase không đọc hay ghi được dữ liệu
  bằng anon key. Backend và script của các role kết nối bằng user sở hữu bảng nên không bị ảnh hưởng. Bảng mới tạo
  bằng migration cũng phải bật RLS. Bảng `TEMP` thì không cần, vì chỉ tồn tại trong phiên kết nối.
- Gói Free tự tạm dừng project sau khoảng một tuần không có hoạt động (dữ liệu vẫn giữ). Khi đó vào dashboard
  Supabase bấm khôi phục.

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
| `dim_product` | R2 (sync từ Silver) | `product_key` |
| `review`, `review_revision` | R2 (sync từ Silver); R1 (pg-sink) với review mới | `review_key`; `(review_id, content_hash)` |
| `prediction_set` | R3 (`scripts.prediction_set`) | `prediction_set_id` |
| `dim_aspect`, `aspect_applicability` | migration theo taxonomy AI | khóa chính |
| `absa_prediction`, `absa_aspect` | R1 pg-sink `ingestion/src/absa_results_consumer.py` (từ `absa.results.v1`); backfill `run_bulk_offline.py upload` (cùng hàm `flush_absa`) | `(revision_id, prediction_set_id)` |
| `mart_review_window`, `mart_aspect_window`, `alert`, `pipeline_run` | R2 (`sync_silver_to_public_gold.py`) | `UNIQUE NULLS NOT DISTINCT` theo cửa sổ thời gian và phạm vi |

### Bảng theo tầng dữ liệu (từ 03/12)

Tiền tố tên bảng theo tầng: `bronze_*` chỉ chứa dữ liệu thô, `silver_*` là dữ liệu đã làm sạch, Gold giữ nguyên tên
cũ vì backend đang đọc (chưa đổi sang `gold_*`). Bronze và Silver hiện nằm trên **DB chung** (hiện là Neon, gói 1 GB,
khoảng 565 MB sau khi nạp đủ).

| Tầng | Bảng | Nội dung | Bên ghi | Bên đọc |
|---|---|---|---|---|
| Bronze | `de_lakehouse.bronze_raw_reviews` | Review gốc như file nguồn (`payload` JSONB) + `event_id`, `batch_id`, `ingest_timestamp`; khóa `raw_hash` = sha256 dòng gốc. **Hiện chỉ có backfill** (165.525 review Anker, tới 22/08/2021); 15% replay chỉ được ghi khi chạy demo streaming | R1 `bronze_ingest.py` | R1 Silver |
| Bronze | `de_lakehouse.bronze_dim_products` | Danh mục 561 sản phẩm Anker (category map sang taxonomy v2 ở bước Silver) | R1 `load_products_meta.py` | R1 Silver |
| Silver | `public.silver_reviews_clean` | Review Anker chính hãng, đúng 5 ngành, text sạch, `content_hash`, `event_id` nối về Bronze. Đúng: **156.847** dòng | R1 Spark `silver_backfill.py` / `silver_streaming.py` | R2 sync, `run_bulk_offline.py export` |
| Silver | `public.silver_reviews_filtered` | Review hãng khác / không chính hãng / ngoài 5 ngành (`filter_reason`). Đúng: **6.856** dòng | R1 Spark | — |
| Gold | `dim_product`, `review`, `review_revision`, `absa_prediction`, `absa_aspect`, `mart_*`, `alert`, `pipeline_run` | Như bảng ở trên | R2 sync; R1 / backfill ghi `absa_*` | **Backend** (chỉ đọc Gold) |

- `de_lakehouse` **chỉ chứa Bronze**. Các bảng cũ `de_lakehouse.silver_reviews_clean`, `silver_reviews_filtered`,
  `silver_reviews_absa`, `bronze_prod_clean_review`, `bronze_dim_product`, view `vw_silver_reviews_for_gold` đã bỏ.
  Postgres local của R1 dùng cùng tên: `silver_fact_cleaned_reviews` (trước là `fact_cleaned_reviews`),
  `de_lakehouse.bronze_dim_products` (trước là `dim_products`); `ensure_handoff_schema` tự đổi tên DB local cũ.
- Kết quả AI **không** lưu bản trung gian ở `de_lakehouse` nữa: sink ghi thẳng `absa_prediction` + `absa_aspect`.
  Kết quả lỗi không ghi đè `ok`; chạy lại toàn bộ (`overwrite_ok`) thì `ok` mới thay `ok` cũ.
- **Backend:** không đổi tên bảng, không đổi API. `sentiment` có thể là `mixed`: từ 03/12 khi model gắn cùng một
  aspect vừa khen vừa chê, validator AI gộp thành `mixed` (trước đây cả review thành `invalid_output`). Frontend đã có
  nhãn "Vừa khen vừa chê". Gold hiện chỉ đếm `negative` vào `negative_count`, nên `mixed` không tính là phàn nàn.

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

**Thay đổi schema** luôn là một file migration mới (file tiếp theo là `005_<mô-tả>.sql`). Không sửa file đã chạy, vì
bảng `schema_migrations` đánh dấu file đó là đã áp dụng nên sẽ không chạy lại.

## 9. Hướng dẫn tích hợp cho từng role

### R1 — ghi review mới và kết quả AI

Review lịch sử (bộ CSV) do R2 nạp ([R2](#r2--nạp-dữ-liệu-thật-và-gold-lên-supabase)). R1 làm ba việc: ghi review
mới khi crawl live, gửi review đang chờ cho AI (Router), và ghi kết quả AI từ topic `absa.results.v1` (hợp đồng
`absa_result_v1` trong `ai_model/src/contracts.py`).

Router và pg-sink dùng một `prediction_set_id` cấu hình cố định, trùng với id của AI worker, chứ không tự lấy set
đang active. Nhờ vậy AI chạy được cho một phiên bản mới trong khi dashboard vẫn đọc phiên bản cũ (xem
[R3](#r3--khai-báo-phiên-bản-ai-và-taxonomy)).

**Lọc và khóa giống R2.** Review live chỉ được ghi khi là hàng Anker thuộc một trong các nhóm của taxonomy. Dùng lại
`map_category()` và điều kiện brand trong `data_engineer/src/bronze_silver_kafka_pg.py`, không viết bộ lọc thứ hai.
Khóa cũng theo định dạng của script đó: `product_key = 'amazon:' || parent_asin`, `review_key` như cột cùng tên ở
Silver.

**`content_hash` = `md5(text)`** (hex chữ thường, UTF-8). `text` là `full_text_for_nlp`, hoặc `review_text_clean`
nếu trường kia rỗng, đã bỏ khoảng trắng hai đầu. Script của R2 tính theo đúng quy tắc này. Tính khác đi thì một review
cũ crawl lại sẽ bị coi là đã sửa nội dung, sinh revision mới và quay về trạng thái chờ AI. `full_text_for_nlp` gồm cả
tiêu đề review, mà tiêu đề có thể lộ số sao ("Five Stars"). Nhóm chưa chốt có đổi sang `review_text_clean` hay không
([mục 12](#12-các-điểm-cần-nhóm-chốt), dòng 7). Nếu đổi thì phải đổi trước khi chạy AI trên toàn bộ dữ liệu.

#### Ghi review mới (từ `reviews.raw.v1`)

Mỗi message ghi trong một transaction, và chỉ commit Kafka offset **sau khi** transaction thành công:

```sql
-- 0. Sản phẩm: tạo nếu chưa có. Thiếu bước này thì review của sản phẩm mới vi phạm khóa ngoại product_id
INSERT INTO dim_product (product_key, category_id, product_name, sku)
VALUES (%(product_key)s, %(category_id)s, %(product_name)s, %(parent_asin)s)
ON CONFLICT (product_key) DO UPDATE SET product_name = EXCLUDED.product_name
WHERE dim_product.product_name IS DISTINCT FROM EXCLUDED.product_name;

-- 1. Review: một dòng cho mỗi review_key. product_id và category_id lấy từ dim_product, như script của R2
INSERT INTO review (review_key, product_id, category_id, review_created_at)
SELECT %(review_key)s, dp.product_id, dp.category_id, %(review_created_at)s
FROM dim_product dp
WHERE dp.product_key = %(product_key)s
ON CONFLICT (review_key) DO UPDATE SET updated_at = now()
RETURNING review_id;

-- 2. Nội dung: chỉ tạo revision khi content_hash mới
INSERT INTO review_revision (review_id, content_hash, "text", rating, fetched_at, ingest_mode, first_event_id)
VALUES (%(review_id)s, %(content_hash)s, %(text)s, %(rating)s, %(fetched_at)s, 'live', %(event_id)s)
ON CONFLICT (review_id, content_hash) DO NOTHING
RETURNING revision_id;
-- Có revision_id trả về: UPDATE review SET current_revision_id = <revision_id> WHERE review_id = <review_id>;
```

#### Gửi review cho AI (Router)

Router chạy hai lượt, cả hai nhận `%(prediction_set_id)s`. Lượt 1 lấy các review chưa có kết quả nào. Router đi
theo thứ tự `revision_id` và lưu mốc (`after_revision_id`) sau mỗi lô, ngay khi `producer.flush()` thành công. Nếu
Router dừng giữa chừng, lần chạy sau đi tiếp từ mốc chứ không gửi lại từ đầu:

```sql
SELECT rr.revision_id, r.review_key, rr.content_hash, r.category_id, rr."text"
FROM review r
JOIN review_revision rr ON rr.revision_id = r.current_revision_id
LEFT JOIN absa_prediction ap
       ON ap.revision_id = rr.revision_id
      AND ap.prediction_set_id = %(prediction_set_id)s
WHERE rr.has_text
  AND ap.prediction_id IS NULL
  AND rr.revision_id > %(after_revision_id)s   -- mốc đã lưu; lần đầu là 0
ORDER BY rr.revision_id
LIMIT %(batch_size)s;
```

Lượt 2 gửi lại các review bị `model_error` (timeout, hết bộ nhớ…). Không gửi lại `invalid_output`, vì đó là kết
quả sau khi worker đã tự thử lại. Mỗi lần thử cách nhau ít nhất 30 phút. Sau 24 giờ kể từ lần lỗi đầu tiên thì
ngừng. `stored_at` là lúc ghi kết quả đầu tiên, bước 3 bên dưới không cập nhật cột này:

```sql
SELECT rr.revision_id, r.review_key, rr.content_hash, r.category_id, rr."text"
FROM review r
JOIN review_revision rr ON rr.revision_id = r.current_revision_id
JOIN absa_prediction ap
  ON ap.revision_id = rr.revision_id
 AND ap.prediction_set_id = %(prediction_set_id)s
WHERE ap.status = 'model_error'
  AND ap.predicted_at < now() - interval '30 minutes'
  AND ap.stored_at > now() - interval '24 hours'
ORDER BY rr.revision_id;
```

Chỉ chạy lượt 2 khi hàng đợi request đã hết, tức consumer lag của worker bằng 0. Nếu chạy lúc hàng đợi còn dài, một
review vừa gửi lại vẫn đang nằm chờ và sẽ bị gửi thêm lần nữa. Lúc hàng đợi hết cũng là lúc nên chạy lượt 1 từ mốc 0
một lần, để lấy nốt những revision bị sót do commit muộn hơn revision có id lớn hơn. Message có gửi trùng cũng không
làm sai dữ liệu: kết quả `ok` thứ hai của cùng một revision không trả về `prediction_id` ở bước 3, nên bước 4 bị bỏ
qua.

#### Ghi kết quả AI (từ `absa.results.v1`)

Cùng quy tắc transaction và Kafka offset như khi ghi review:

```sql
-- 3. Tìm revision theo review_key + content_hash của bản ghi kết quả. Lỗi không được ghi đè một kết quả ok
INSERT INTO absa_prediction (revision_id, prediction_set_id, status, error_message, predicted_at)
SELECT rr.revision_id, %(prediction_set_id)s, %(status)s, %(error_message)s, %(predicted_at)s
FROM review r
JOIN review_revision rr ON rr.review_id = r.review_id AND rr.content_hash = %(content_hash)s
WHERE r.review_key = %(review_key)s
ON CONFLICT (revision_id, prediction_set_id) DO UPDATE
SET status = EXCLUDED.status, error_message = EXCLUDED.error_message, predicted_at = EXCLUDED.predicted_at
WHERE absa_prediction.status <> 'ok'
RETURNING prediction_id;
-- Không trả dòng nào: revision không tồn tại (ghi log) hoặc đã có kết quả ok (bỏ qua).

-- 4. Khía cạnh: chỉ khi bước 3 trả về prediction_id và status = 'ok', mỗi phần tử predictions[] một dòng
INSERT INTO absa_aspect (prediction_id, aspect_id, sentiment, evidence_text, evidence_grounded)
VALUES (...);
```

Cột `has_text` do database tự tính, không cần ghi. Câu 2 và quy tắc "lỗi không ghi đè kết quả ok" của câu 3 có test
trên PostgreSQL 16 (`backend/tests/test_postgres_constraints.py`). Các câu còn lại (0–4 và hai lượt của Router) đã
chạy thử trên DB diễn tập có 157 nghìn review thật. Các tình huống đã thử:

- Sản phẩm mới.
- Lỗi rồi thành công, và thành công rồi lỗi đến muộn.
- Kết quả `ok` gửi trùng.
- Gửi lại `model_error`: còn trong thời gian giãn cách, đã quá 24 giờ, và với `invalid_output`.

### R2 — nạp dữ liệu thật và Gold lên Supabase

**Luồng hiện tại (từ 03/12): Bronze → Silver → Gold đều trên DB chung** (bảng và số dòng đúng ở
[mục 8](#bảng-theo-tầng-dữ-liệu-từ-0312)). Bronze (`de_lakehouse.bronze_*`) là nguồn chuẩn, đã nạp sẵn; R2 không
ghi đè Bronze. Silver dựng lại từ Bronze bằng engine Spark của R1, rồi R2 sync Gold:

```bash
# 1. Bronze (DB chung) -> Silver (DB chung): thay toàn bộ silver_reviews_clean/filtered trong 1 transaction,
#    tự hủy nếu số dòng sai. Kết quả đúng: 156.847 clean + 6.856 filtered. Spark 3.5 cần Java 8/11/17
#    (Windows/WSL: chạy bằng image spark:3.5.7-python3, xem ingestion/README.md).
cd ingestion
BRONZE_DSN="<DB chung>" python src/silver_backfill.py --source bronze-pg --products-source pg --sink pg --replace

# 2. Silver -> public + Gold (cùng DB, không cần SILVER_DSN)
POSTGRES_DSN="<DB chung>" python ../data_engineer/src/sync_silver_to_public_gold.py

# 3. AI (R3): backfill trên Colab bằng run_bulk_offline.py (export -> bundle -> infer -> upload), rồi dựng lại Gold
POSTGRES_DSN="<DB chung>" python ../data_engineer/src/sync_silver_to_public_gold.py --gold-only
```

Việc R2 còn phải làm sau khi sync: xóa các dòng `review` không còn trong `silver_reviews_clean` (review giai đoạn
replay và review cũ sót lại, khoảng 11,9 nghìn dòng ngày 03/12). Xóa `review` kéo theo `review_revision` và kết quả AI
của chúng (FK `ON DELETE CASCADE`), nên chạy trước khi upload kết quả AI backfill.

**Luồng cũ, KHÔNG dùng nữa:** `bronze_silver_kafka_pg.py` nạp CSV của R1 vào `de_lakehouse.bronze_prod_clean_review` /
`de_lakehouse.silver_reviews_clean` (đã bỏ). Phần dưới giữ lại để tham khảo cách dùng `SILVER_DSN` khi Silver nằm ở
DB khác DB serving.

```bash
# 0. Một lần: thư viện, Postgres và Kafka local (trong project/)
pip install -r data_engineer/requirements.txt
docker compose up -d db
docker compose -f docker-compose.kafka.yml up -d kafka

# 1. CSV của R1 (thư mục data/ cạnh project/, không commit) -> Bronze/Silver (Postgres local) + Kafka. Khoảng 2 phút
export SILVER_DSN="postgresql://anker:anker@localhost:5436/anker_si"
python data_engineer/src/bronze_silver_kafka_pg.py --pg-dsn "$SILVER_DSN" \
    --dim-csv ../data/dim_products.csv --reviews-csv ../data/prod_cleaned_reviews.csv

# 2. Silver (local) -> public + Gold (Supabase). Khoảng 3 phút, phần lớn là đẩy 125 MB lên Supabase
export POSTGRES_DSN="postgresql://postgres.<project-ref>:<mật khẩu>@aws-1-ap-southeast-1.pooler.supabase.com:5432/postgres?sslmode=require"
python data_engineer/src/sync_silver_to_public_gold.py

# Khi có thêm kết quả AI (R1 ghi) hoặc sau khi đổi prediction set: chỉ dựng lại Gold, khoảng 1 phút
python data_engineer/src/sync_silver_to_public_gold.py --gold-only
```

Trên PowerShell, thay `export X="..."` bằng `$env:X = "..."`. Mật khẩu có ký tự đặc biệt thì phải URL-encode
([mục 8](#môi-trường-database)). Khi có `SILVER_DSN`, bước 2 chép Silver vào một bảng tạm trên Supabase, bảng này tự
mất sau khi chạy xong. Bước 2 cần một `prediction_set` đang active, và set này đã được đăng ký sẵn (xem R3).

Sau bước 2, dashboard có số review theo nhóm, sản phẩm và thời gian. Mọi review ở trạng thái chờ AI, các màn khía
cạnh và cảnh báo còn trống cho tới khi có kết quả AI và chạy lại `--gold-only`.

- **Không** dùng `--replace-seed` trên Supabase: lệnh này `TRUNCATE` cả kết quả AI.
- **Không** chạy `run_all.py --publish-pg` vào Supabase: E04 tạo bảng `mart_aspect_window`, `pipeline_run` trùng tên
  nhưng khác cấu trúc với bảng của API.
- **Không** chép bảng từ DB local lên Supabase bằng công cụ, và không gỡ ràng buộc để chép cho được. Id và
  prediction set ở máy local không khớp với Supabase. Script đã lo đủ phần upsert và Gold.
- Chạy lại bao nhiêu lần cũng được. Upsert chỉ ghi những dòng thay đổi, còn Gold của `prediction_set` được xóa và ghi
  lại trong một transaction.
- Nạp xong thì chạy đối soát ([mục 6](#đối-soát-ui--api--gold-t07)).

Quy ước Gold mà script đang tuân theo:

- Ghi đủ các tổ hợp `window_type` × `scope` ở [mục 8](#quy-ước) cho `prediction_set` đang active.
- Tỷ lệ có mẫu số bằng 0 thì ghi `NULL`, không ghi `0`.
- `mention_count` và `negative_count` chỉ tính trên review có kết quả `ok`. Review `pending` hoặc lỗi vẫn được tính
  vào `text_review_count`.
- Ghi `data_as_of` và `run_id`, đồng thời thêm một dòng vào `pipeline_run` cho mỗi lần chạy.

### R3 — khai báo phiên bản AI và taxonomy

Phiên bản hiện tại `qwen35_2b_prompt_v1_taxonomy_v2` đã được đăng ký và đang active trên Supabase (26/11). Chỉ
cần làm lại bước dưới khi đổi model, prompt hoặc taxonomy, và khi đó đổi luôn id (quy ước trong `runtime.toml`).
Trong `backend/`, với `.env` trỏ tới Supabase:

```bash
python -m scripts.prediction_set list   # set nào đang active, số kết quả AI và số dòng Gold của từng set

# 1. Đăng ký phiên bản mới nhưng CHƯA bật. Giá trị lấy từ ai_model/conf/runtime.toml [prediction_set]
python -m scripts.prediction_set register --id <id mới> --model "<model>@<revision>" --prompt <prompt_version>

# 2. R1 chạy Router và pg-sink với prediction_set_id = <id mới>. Trong lúc này dashboard vẫn đọc set cũ.

# 3. AI chạy xong: R2 dựng Gold cho set mới (lệnh chạy trong project/). Gold của set cũ giữ nguyên
python data_engineer/src/sync_silver_to_public_gold.py --gold-only --prediction-set-id <id mới>

# 4. Xem lại số kết quả và Gold bằng lệnh list, rồi bật. Gold đã có sẵn nên dashboard chuyển sang set mới ngay
python -m scripts.prediction_set activate --id <id mới>

# Quay lại phiên bản cũ: kết quả và Gold của nó vẫn còn
python -m scripts.prediction_set activate --id <id cũ>
```

`register --activate` vẫn đăng ký và bật luôn trong một lệnh. Lệnh này chỉ hợp cho phiên bản đầu tiên, lúc chưa có
set nào để dashboard đọc. Bật một set chưa có Gold thì dashboard báo `GOLD_NOT_READY` cho tới khi R2 chạy bước 3.

Script từ chối taxonomy khác `docs/taxonomy_v2.json`, vì API bỏ qua những set đó. Nó cũng từ chối đăng ký lại một id
đã có với model, prompt hoặc taxonomy khác.

Set hiện tại đã active từ đầu và chưa có kết quả nào. Với set này, R2 chỉ chạy `--gold-only` sau khi AI chạy xong
một đợt. Dashboard đọc Gold, nên số liệu chỉ đổi khi Gold được dựng lại. Dựng Gold khi mới có vài phần trăm kết quả
thì cảnh báo sẽ tính trên mẫu quá nhỏ.

Taxonomy được nạp vào `dim_aspect` (danh sách khía cạnh) và `aspect_applicability` (khía cạnh nào áp dụng cho
ngành hàng nào, giá trị `true`/`false`). Tại mỗi thời điểm chỉ có **một** `prediction_set` active, điều này do
database bảo đảm.

## 10. Quy trình làm việc

1. Tạo nhánh từ `main` theo mẫu `r<role>/<mã-việc>-<mô-tả>`, ví dụ `r4/w03-dashboard`, `r1/d04-pg-sink`.
2. Commit theo mẫu `<loại>(<mã việc>): <mô tả>`, ví dụ `feat(W03): màn tổng quan`, `fix(D04): upsert revision`.
3. Mở Pull Request vào `main`, điền đủ template. Nút merge chỉ mở khi check `CI passed` đạt
   ([mục 11](#chặn-merge-khi-ci-chưa-đạt)). Không push thẳng vào `main`.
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
| `Frontend · lint + test + build` | `npm ci`, `npm test`, `npm run build` (kiểm tra kiểu TypeScript) trong `frontend/` |
| `CI passed` | Chạy sau cùng; chỉ đạt khi **tất cả** job trên đều đạt. Đây là check duy nhất cần bắt buộc |

### Chặn merge khi CI chưa đạt

Ruleset trong `.github/rulesets/protect-main.json` áp dụng cho `main` và `dev`. Nội dung ruleset:

- mọi thay đổi phải đi qua Pull Request;
- check `CI passed` phải đạt;
- nhánh của PR phải cập nhật theo commit mới nhất của nhánh đích, để CI chạy trên đúng code sẽ được merge;
- không cho force push hay xóa nhánh;
- không ai được bỏ qua ruleset, kể cả admin.

GitHub không tự đọc file này. Người có quyền admin của repo làm một lần như sau:

1. Vào repository → **Settings → Rules → Rulesets**.
2. Mở menu **New ruleset → Import a ruleset**, chọn file `.github/rulesets/protect-main.json`.
3. Kiểm tra lại rồi bấm **Create**.

Có thể tạo bằng API thay cho giao diện. Token cần quyền *Administration: write* trên repo:

```bash
curl -X POST \
  -H "Accept: application/vnd.github+json" \
  -H "Authorization: Bearer <TOKEN>" \
  https://api.github.com/repos/All-CO4033-261/anker-intelligence/rulesets \
  -d @.github/rulesets/protect-main.json
```

Kiểm tra: mở một PR có test lỗi. Nút merge phải bị khóa với thông báo *Required status check "CI passed" is failing*.

Lưu ý:

- **Repo private của organization dùng gói Free sẽ không được áp dụng ruleset.** Muốn ruleset có hiệu lực thì
  chuyển repo sang public, hoặc nâng organization lên gói có hỗ trợ (GitHub Team, hoặc gói qua GitHub Education).
- Muốn bắt buộc có người review, đổi `required_approving_review_count` trong file JSON từ `0` thành `1`.
- Khi thêm job mới vào workflow, thêm tên job vào `needs` của `CI passed`. Ruleset không cần sửa.

### Triển khai lên Render

Khi push vào nhánh deploy (mặc định `main`) và `CI passed` đạt, job `Deploy to Render` gọi Deploy Hook. Render
không tự deploy khi có commit mới; chỉ deploy khi CI đã đạt.

| Thành phần trên Render | Cấu hình |
|---|---|
| Database | Dùng Supabase ([mục 8](#môi-trường-database)), không tạo Postgres trên Render |
| Web Service (backend) | Region Singapore · Runtime Docker · Dockerfile Path `backend/Dockerfile` · Docker Build Context `.` · Health Check Path `/api/v1/health` · **Auto-Deploy: Off** |
| Biến môi trường | `DATABASE_URL` = chuỗi Session pooler của Supabase · `CORS_ORIGINS` = `["https://<frontend>.onrender.com"]` |
| Static Site (frontend) | Root Directory `frontend` · Build `npm ci && npm run build` · Publish `dist` · Rewrite `/*` → `/index.html` |

Trong **Static Site frontend → Redirects/Rewrites**, sửa dòng `/*` đang có (hoặc thêm nếu thiếu).
Đặt **Destination** là `/index.html`, **Action** là **Rewrite**, rồi lưu. Nếu có các quy tắc
riêng, đặt dòng `/*` ở cuối. React Router cần URL gốc để mở đúng trang và bộ lọc.

Kiểm tra bằng `curl.exe -I "https://anker-intelligence-1.onrender.com/data?category_id=cable"`.
Kết quả đúng là HTTP 200 ngay ở phản hồi đầu tiên. Nếu thấy HTTP 301 với `Location: /index.html`,
hãy kiểm tra action của dòng đang khớp. Thử mở trực tiếp một URL chi tiết như `/products/p_001`
và nhấn F5 để kiểm tra cả route nhiều cấp. [Quy tắc rewrite của Render](https://render.com/docs/redirects-rewrites)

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
| 6 | Cảm xúc `mixed` có tính vào `negative_count` hay không | Chưa chốt. Dữ liệu minh họa và script Gold của R2 hiện chỉ đếm `negative` |
| 7 | Đổi `review_revision.text` và `content_hash` sang `review_text_clean`, bỏ tiêu đề | Tiêu đề có thể lộ số sao ("Five Stars"), mà AI không được biết số sao. Chưa chốt, cần R1, R2, R3. Phải đổi **trước** khi chạy AI trên toàn bộ dữ liệu: đổi sau thì hash mới không khớp với kết quả đã có, mọi review quay về chờ AI |
| 8 | Spark đứng ở đâu trong luồng dữ liệu thật | Gold lên web do script SQL tạo, còn E04 (`--publish-pg`) ghi ra cấu trúc khác `001_init.sql`. Chưa chốt, cần R2: hoặc ghi rõ Spark là nhánh phân tích offline, hoặc sửa E04 ghi đúng cấu trúc của API |

## 13. Dữ liệu và liêm chính học thuật

- Dữ liệu nạp bởi `scripts.seed` (8 sản phẩm, 41 review, nhãn AI và số liệu Gold) là **dữ liệu minh họa viết tay**
  để phát triển và kiểm thử. Không dùng số liệu này trong báo cáo hay khi trình bày kết quả. Khi đang hiển thị dữ
  liệu này, `prediction_set_id` là `ps_seed_v2`.
- Dữ liệu thật phải lấy từ nguồn được phép sử dụng, ghi rõ nguồn và giới hạn. Không đưa dữ liệu cá nhân lên
  repository.
- Mọi phần có sử dụng công cụ AI hỗ trợ phải được khai báo trong chương *Tuyên bố sử dụng công cụ AI* của báo cáo.
