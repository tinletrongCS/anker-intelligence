#!/usr/bin/env python3
"""Đẩy batch comment tiêu cực (demo/negative_batch.jsonl) lên Kafka theo đợt.

Demo hướng 1 (comment chê -> alert): gửi hết 1 đợt nhỏ, xem review chê chảy qua
Spark Job 1 -> Silver -> absa.requests.live.v1 -> AI chấm negative -> alert.

Demo hướng 2 (chia đợt): --wave-size N sẽ gửi N review/đợt, nghỉ --wave-delay
giây giữa các đợt, in rõ "Đợt 1/2/3: đã gửi X".

Ví dụ (từ thư mục ingestion):
  # topic smoke an toàn (job smoke đọc topic này)
  python demo/produce_negative_batch.py --topic spark.smoke.raw.v1

  # topic thật reviews.raw.v1, chia 3 đợt 10/10/5, mỗi đợt cách 30s
  python demo/produce_negative_batch.py --topic reviews.raw.v1 --wave-size 10 --wave-delay 30

Yêu cầu: Kafka đang chạy (docker compose ở repo Bigdata), confluent-kafka đã cài.
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

from confluent_kafka import Producer

BATCH = Path(__file__).resolve().parent / "negative_batch.jsonl"


def main() -> int:
    ap = argparse.ArgumentParser(description="Produce batch comment tiêu cực lên Kafka theo đợt")
    ap.add_argument("--topic", default="spark.smoke.raw.v1", help="Topic đích (mặc định topic smoke)")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--wave-size", type=int, default=0, help="Số review mỗi đợt; 0 = gửi hết 1 đợt")
    ap.add_argument("--wave-delay", type=float, default=30.0, help="Số giây nghỉ giữa các đợt")
    ap.add_argument("--rate", type=float, default=0.0, help="Tốc độ trong đợt (msg/giây); 0 = nhanh nhất")
    args = ap.parse_args()

    lines = [ln for ln in BATCH.read_text(encoding="utf-8").splitlines() if ln.strip()]
    wave_size = args.wave_size or len(lines)
    waves = [lines[i : i + wave_size] for i in range(0, len(lines), wave_size)]

    p = Producer({"bootstrap.servers": args.bootstrap, "acks": "all"})
    sent = 0
    for w, wave in enumerate(waves, start=1):
        for line in wave:
            p.produce(args.topic, value=line.encode("utf-8"))
            sent += 1
            if args.rate > 0:
                p.poll(0)
                time.sleep(1.0 / args.rate)
        p.flush(30)
        print(f"Đợt {w}/{len(waves)}: đã gửi {len(wave)} review (tổng {sent}/{len(lines)}) -> {args.topic}", flush=True)
        if w < len(waves):
            print(f"  ... nghỉ {args.wave_delay:.0f}s trước đợt {w + 1} (Ctrl+C để dừng)", flush=True)
            time.sleep(args.wave_delay)
    print(f"Xong: {sent} review -> {args.topic}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
