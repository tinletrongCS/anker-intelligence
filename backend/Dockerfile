# Build từ thư mục project/ (xem docker-compose.yml) để copy được cả database/migrations
FROM python:3.12-slim

WORKDIR /app

COPY backend/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY backend/ /app/
COPY database/ /database/
COPY docs/taxonomy_v2.json /docs/taxonomy_v2.json

EXPOSE 8000

# Áp dụng migration còn thiếu rồi mới chạy API.
# Render truyền cổng qua biến PORT; chạy local thì mặc định 8000.
CMD ["sh", "-c", "python -m scripts.init_db && exec uvicorn main:app --host 0.0.0.0 --port ${PORT:-8000} --proxy-headers --forwarded-allow-ips '*'"]
