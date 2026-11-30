"""Frozen copy of the DE category mapping (product -> taxonomy_v2 category).

Source: ``origin/data_engineer@1a84668:data_engineer/src/bronze_silver_kafka_pg.py``, ``map_category`` and its
keyword constants, copied verbatim so the SFT dataset uses the same category semantics as the DE pipeline. The
DE module is not imported because it needs psycopg/kafka. The DE ``--asin-map-csv`` override file is not in the
repository, so the override is empty here. If DE changes the mapping, update this copy and the source revision in
``conf/sft_v1.yaml`` together.
"""

from __future__ import annotations

SOURCE_REVISION = "origin/data_engineer@1a84668:data_engineer/src/bronze_silver_kafka_pg.py:map_category"

VALID_CATEGORIES = {"wired_charger", "wireless_charger", "cable", "power_bank", "phone_case"}

WIRELESS_KEYWORDS = (
    "wireless",
    "maggo",
    "magsafe",
    "qi2",
    "qi ",
    "charging pad",
    "charging stand",
    "magnetic charger",
    "magnetic charging",
)
PHONE_CASE_KEYWORDS = (
    "iphone",
    "galaxy",
    "pixel",
    "phone case",
    "slim case",
    "magnetic case",
    "bumper",
    "protective case for",
)
NON_PHONE_CASE_KEYWORDS = (
    "travel case",
    "carrying case",
    "storage bag",
    "organizer",
    "earbud",
    "soundcore",
    "pouch",
    "sleeve for laptop",
    "macbook",
)
OUT_OF_SCOPE_CATEGORIES = {
    "WIRELESS_AUDIO",
    "EARPHONES",
    "HEADPHONES",
    "SPEAKER",
    "HUB",
    "DOCK",
    "USB_HUB",
    "DOCKING_STATION",
    "AUDIO",
    "WEBCAM",
    "PROJECTOR",
}


def map_category(
    parent_asin: str,
    raw_category: str | None,
    title: str | None,
    categories_json: str | None,
    asin_override: dict[str, str] | None = None,
) -> tuple[str | None, str | None]:
    """(category_id, None) or (None, exclusion_reason). Logic identical to DE map_category."""
    asin_override = asin_override or {}
    if parent_asin in asin_override:
        cat = asin_override[parent_asin]
        if cat in VALID_CATEGORIES:
            return cat, None
        return None, "out_of_scope_category"

    raw = (raw_category or "").strip().upper()
    text_blob = f"{title or ''} {categories_json or ''}".lower()

    if raw in OUT_OF_SCOPE_CATEGORIES or any(
        kw in text_blob
        for kw in ("usb-c hub", "usb hub", "docking station", "earbuds", "headphones", "bluetooth speaker")
    ):
        return None, "out_of_scope_category"

    if raw in ("POWER_BANK", "PORTABLE_CHARGER") or any(
        kw in text_blob for kw in ("power bank", "powercore", "portable charger")
    ):
        return "power_bank", None

    if raw in ("CHARGING_CABLE", "CABLE", "USB_CABLE") or (
        "cable" in text_blob and "charger" not in text_blob and "hub" not in text_blob
    ):
        return "cable", None

    if raw == "WIRELESS_CHARGER":
        return "wireless_charger", None

    if raw in ("FAST_CHARGER", "WALL_CHARGER", "CAR_CHARGER", "CHARGER", "WIRED_CHARGER"):
        if any(kw in text_blob for kw in WIRELESS_KEYWORDS):
            return "wireless_charger", None
        return "wired_charger", None

    if raw in ("PHONE_CASE", "ACCESSORY_CASE", "CASE"):
        if any(kw in text_blob for kw in NON_PHONE_CASE_KEYWORDS):
            return None, "out_of_scope_category"
        if raw == "PHONE_CASE" or any(kw in text_blob for kw in PHONE_CASE_KEYWORDS):
            return "phone_case", None
        return None, "unverified_accessory_case"

    return None, "out_of_scope_category"
