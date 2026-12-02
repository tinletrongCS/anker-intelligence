# Demo: batch comment tiêu cực (raw → lakehouse → alert)

Batch cứng 25 review rating 1–2 sao, phủ 5 ngành taxonomy v2 (mỗi ngành 5),
dùng `parent_asin` Anker thật nên map đúng `category_id`, không bị lọc third-party.
Đã kiểm chứng qua `spark_cleaning.process_raw_payload`: 25/25 valid, 0 DLQ,
25/25 được xếp hàng ABSA.

## File trong thư mục này

| File | Việc |
|---|---|
| `make_negative_batch.py` | Sinh `negative_batch.jsonl` (sửa nội dung comment thì chạy lại file này) |
| `negative_batch.jsonl` | 25 raw payload đúng format topic `reviews.raw.v1` |
| `produce_negative_batch.py` | Đẩy batch lên Kafka, có chia đợt |

## Chuẩn bị

```powershell
cd C:\bachkhoa\261\Bigdata
docker compose up -d            # Kafka + Postgres

cd C:\bachkhoa\261\anker-intelligence\ingestion
```

Spark Job 1 phải đang chạy streaming (xem mục Spark Job 1 trong `ingestion/README.md`).
Muốn thấy alert cuối đường thì service AI phải đang consume hàng đợi ABSA.

## Demo hướng 1 — comment chê → alert

Gửi hết 25 comment trong 1 đợt:

```powershell
python demo/produce_negative_batch.py --topic reviews.raw.v1
# an toàn hơn khi thử với job smoke: --topic spark.smoke.raw.v1
```

Luồng: raw → Spark Job 1 (clean/normalize/dedupe) → Silver nhận ngay →
`absa.requests` → AI chấm negative → alert.

## Demo hướng 2 — chia đợt

25 review, `--wave-size 10` → Đợt 1: 10, Đợt 2: 10, Đợt 3: 5:

```powershell
python demo/produce_negative_batch.py --topic reviews.raw.v1 --wave-size 10 --wave-delay 30
```

Script in `Đợt 1/3: đã gửi 10...` rồi nghỉ 30s giữa các đợt.
Thêm `--rate 2` nếu muốn mỗi message cách nhau 0,5s cho dễ nhìn.

## Lưu ý khi diễn lại

Batch dùng `review_id` tất định: gửi lại nguyên batch sẽ bị dedupe bỏ qua.
Muốn demo lại từ đầu: xóa checkpoint của Spark job, hoặc sinh batch mới bằng
cách sửa comment trong `make_negative_batch.py` rồi chạy lại.

## Thời gian tham khảo (1 container Spark local, job đã nóng)

| Cỡ batch | Vào Silver |
|---|---|
| 25 (batch này) | ~5–15 giây |
| 1.000 | ~30 giây – 2 phút |
| 10.000 | ~3–8 phút |
| 50.000 | ~15–40 phút |

Đo chính xác: so `fetched_at` trong Silver (theo `batch_id='demo_negative_v1'`)
với giờ bấm produce.
