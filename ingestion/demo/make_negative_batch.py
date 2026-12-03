#!/usr/bin/env python3
"""Sinh batch cứng comment TIÊU CỰC để demo/test luồng raw -> lakehouse -> alert.

Batch gồm 25 review rating 1-2 sao, phủ 5 ngành taxonomy v2, dùng parent_asin
Anker thật (lấy từ output_csv/dim_products.csv) để map đúng category_id và
không bị lọc third-party. Có 2 review chèn HTML/URL cố ý để demo bước clean.

Chạy:  python demo/make_negative_batch.py
Ra:    demo/negative_batch.jsonl  (raw payload đúng format reviews.raw.v1)

Đẩy lên Kafka (chia đợt): xem demo/produce_negative_batch.py
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

OUT = Path(__file__).resolve().parent / "negative_batch.jsonl"
BASE_TS_MS = 1_700_000_000_000  # 2023-11-14, cộng dồn để review_id không trùng

# parent_asin Anker thật theo ngành (dim_products.csv) + comment chê viết tay.
# (rating, title, text)
NEGATIVE: dict[str, list[tuple[float, str, str]]] = {
    "wired_charger": [
        (1.0, "Dangerously hot", "Charger got so hot after 20 minutes I could not hold it. Smelled like burning plastic. Returned immediately, this is a fire risk."),
        (1.0, "Stopped working in a week", "Worked for six days then completely dead. No light, no charge, nothing. Very disappointed for the price."),
        (2.0, "Charges painfully slow", "Takes over 4 hours to charge my phone to 80 percent. My old charger was twice as fast. Not fast charging at all."),
        (1.0, "Sparks when plugging in", "Saw small sparks twice when plugging into the wall outlet. Unplugged it and threw it away. Scary."),
        (2.0, "Loose prongs, falls out", "The prongs are loose and the charger keeps sliding out of the socket. Charging stops randomly overnight."),
    ],
    "power_bank": [
        (1.0, "Battery swelled up", "After two months the power bank swelled and the case started to split open. Afraid to use it now, looks dangerous."),
        (1.0, "Dies at 40 percent", "Display shows 40 percent then it just shuts off. Never got more than one full phone charge out of it."),
        (2.0, "Gets hot and slows down", "Gets uncomfortably hot while charging and the output drops to a trickle. Not the capacity advertised."),
        (1.0, "Stopped holding charge", "Left it fully charged for a week and it was empty when I needed it. Self discharge is terrible."),
        (1.0, "Port broke inside", "The USB-C port pushed inside the housing after a few uses. Now it rattles and will not charge anything."),
    ],
    "wireless_charger": [
        (1.0, "Disconnects all night", "Phone shows charging when I put it down but in the morning it is at 30 percent. It disconnects every few minutes."),
        (2.0, "So slow it is useless", "Charged my phone from 20 to 45 percent in two hours. Wireless charging this slow is pointless."),
        (1.0, "Overheats my phone", "Phone gets burning hot on this pad and shows a temperature warning. Worried it is killing my battery."),
        (1.0, "Stopped detecting phone", "After a month the pad no longer detects my phone at all, with or without a case. Light just blinks red."),
        (2.0, "Alignment nightmare", "You have to place the phone in the exact perfect spot or nothing happens. Half a centimeter off and no charge."),
    ],
    "cable": [
        (1.0, "Frayed in two weeks", "The cable frayed near the connector after two weeks of normal use. Wires are already visible."),
        (1.0, "Connector snapped off", "The metal tip snapped off inside my phone charging port. Had to fish it out with tweezers. Awful quality."),
        (2.0, "Charges then stops", "Works for five minutes then says accessory not supported and stops. Wiggling the cable brings it back briefly."),
        (1.0, "Way slower than original", "My phone takes twice as long to charge with this cable compared to the original one. Data transfer also fails."),
        (2.0, "Stiff and tangles", "Cable is so stiff it tangles itself and pulls my phone off the table. Jacket cracked near both ends."),
    ],
    "phone_case": [
        (1.0, "Cracked on first drop", "Dropped my phone once from waist height and the case cracked at the corner. Phone screen has a scratch now."),
        (2.0, "Yellowed in a month", "Clear case turned yellow and cloudy in about a month. Looks dirty even after washing.<br/>Very disappointed."),
        (1.0, "Buttons impossible to press", "The power button cover is so stiff I have to press with my nail. Volume buttons barely work."),
        (1.0, "Does not fit properly", "Case is loose on one side and the charging port cutout is misaligned, see https://example.com/photo for proof. Cable barely fits."),
        (2.0, "Slippery, no grip", "The back is so slippery the phone slid off my couch arm twice. Offers no grip at all."),
    ],
}

# parent_asin dự phòng theo ngành — CHỈ Anker chính hãng.
# Khi có output_csv/dim_products.csv, script tự lọc lại từ dim và kiểm chứng:
# parent nào trong dim mà brand không phải Anker sẽ bị loại + báo lỗi ngay.
FALLBACK_PARENTS = {
    "wired_charger": "B004YHLGA8",
    "power_bank": "B005NF5NTK",
    "wireless_charger": "B00BHSDEDO",
    "cable": "B00K4VQZCM",
    "phone_case": "B00WTOZVAE",
}

DIM_CSV = Path(__file__).resolve().parents[1] / "output_csv" / "dim_products.csv"


def anker_parents() -> dict[str, str]:
    """Trả {category_id: parent_asin} — chỉ sản phẩm brand_normalized == Anker."""
    if not DIM_CSV.exists():
        print(f"[warn] Không thấy {DIM_CSV} — dùng parent Anker dự phòng đã kiểm chứng.")
        return dict(FALLBACK_PARENTS)

    import csv

    rows = list(csv.DictReader(DIM_CSV.open(encoding="utf-8-sig")))
    brand_of = {
        (r.get("parent_asin") or "").strip().upper(): (r.get("brand_normalized") or "").strip()
        for r in rows
    }
    anker_by_cat: dict[str, str] = {}
    for r in rows:
        cat = (r.get("category_id") or "").strip()
        parent = (r.get("parent_asin") or "").strip().upper()
        if cat in NEGATIVE and parent and brand_of.get(parent) == "Anker":
            anker_by_cat.setdefault(cat, parent)

    parents: dict[str, str] = {}
    for cat in NEGATIVE:
        parent = anker_by_cat.get(cat) or FALLBACK_PARENTS[cat].upper()
        brand = brand_of.get(parent)
        assert brand in (None, "Anker"), (
            f"parent {parent} ({cat}) có brand={brand!r} trong dim — không phải Anker, dừng."
        )
        parents[cat] = parent
    print(f"[ok] Lọc brand từ dim: chỉ Anker — {parents}")
    return parents


def main() -> int:
    parents = anker_parents()
    lines: list[str] = []
    i = 0
    for category, comments in NEGATIVE.items():
        parent = parents[category]
        for rating, title, text in comments:
            i += 1
            ev = {
                "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"demo-negative-{i:02d}")),
                "ingest_timestamp": "2026-12-02T16:30:00+00:00",
                "batch_id": "demo_negative_v1",
                "is_test": False,
                "rating": rating,
                "title": title,
                "text": text,  # text gốc, giống build_absa_request
                "images": [],
                "asin": f"B0DEMO{i:04d}",
                "parent_asin": parent,
                "user_id": f"demo-neg-user-{i:02d}",
                "timestamp": BASE_TS_MS + i * 60_000,
                "helpful_vote": 3,
                "verified_purchase": True,
            }
            lines.append(json.dumps(ev, ensure_ascii=False))
    OUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote={OUT} reviews={len(lines)} categories={len(NEGATIVE)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
