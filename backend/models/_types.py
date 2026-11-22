from sqlalchemy import BigInteger, Integer

# BIGINT trên PostgreSQL; INTEGER trên SQLite để khóa chính tự tăng khi chạy test
BigId = BigInteger().with_variant(Integer(), "sqlite")
