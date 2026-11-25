"""Endpoint phục vụ dashboard: bộ lọc ngành cho Overview, xu hướng theo thời gian, taxonomy."""

import json

from sqlalchemy import select

from core.config import PROJECT_ROOT
from models import MartReviewWindow

API = "/api/v1"


def test_overview_has_ai_status_breakdown(client):
    data = client.get(f"{API}/overview").json()["data"]
    assert data["category_id"] is None
    assert (data["pending_count"], data["error_count"]) == (4, 2)
    assert data["predicted_count"] + data["pending_count"] + data["error_count"] == data["text_review_count"]


def test_overview_filtered_by_category_reads_category_gold(client, db):
    gold = db.scalars(
        select(MartReviewWindow).where(
            MartReviewWindow.window_type == "all",
            MartReviewWindow.scope == "category",
            MartReviewWindow.category_id == "wired_charger",
        )
    ).one()
    data = client.get(f"{API}/overview", params={"category_id": "wired_charger"}).json()["data"]

    assert data["category_id"] == "wired_charger"
    assert (data["review_count"], data["text_review_count"], data["predicted_count"]) == (15, 14, 10)
    assert data["predicted_coverage"] == gold.predicted_coverage
    assert data["top_complaints"][0] == {"aspect_id": "thermal_behavior", "negative_count": 5, "mention_count": 6}


def test_review_trend_by_week(client):
    body = client.get(f"{API}/trends/reviews", params={"window": "week"}).json()
    items = body["data"]["items"]
    assert [item["window_start"] for item in items] == ["2026-10-26", "2026-11-02", "2026-11-09", "2026-11-16"]
    assert sum(item["review_count"] for item in items) == 41
    assert body["meta"]["data_as_of"] == "2026-11-21T20:30:00+07:00"


def test_review_trend_by_category_and_28d(client):
    items = client.get(f"{API}/trends/reviews", params={"window": "28d", "category_id": "phone_case"}).json()["data"][
        "items"
    ]
    assert len(items) == 4
    assert all(item["review_count"] <= 9 for item in items)


def test_aspect_trend_for_one_aspect(client):
    params = {"window": "week", "category_id": "wired_charger", "aspect_id": "thermal_behavior"}
    items = client.get(f"{API}/trends/aspects", params=params).json()["data"]["items"]
    by_week = {item["window_start"]: (item["mention_count"], item["negative_count"]) for item in items}
    assert by_week["2026-11-02"] == (2, 1)
    assert by_week["2026-11-16"] == (4, 4)
    assert {item["aspect_id"] for item in items} == {"thermal_behavior"}


def test_trends_validate_parameters(client):
    assert client.get(f"{API}/trends/aspects", params={"category_id": "laptop"}).status_code == 422
    assert client.get(f"{API}/trends/reviews", params={"window": "month"}).status_code == 422


def test_trends_without_gold(empty_client):
    assert empty_client.get(f"{API}/trends/reviews").json()["error"]["code"] == "GOLD_NOT_READY"


def test_taxonomy(client):
    data = client.get(f"{API}/taxonomy").json()["data"]
    source = json.loads((PROJECT_ROOT / "docs/taxonomy_v2.json").read_text(encoding="utf-8"))
    assert [c["category_id"] for c in data["categories"]] == sorted(source["categories"])
    assert {c["category_id"]: c["aspect_ids"] for c in data["applicability"]} == {
        category: sorted(aspects) for category, aspects in source["categories"].items()
    }
    assert {a["aspect_id"]: (a["display_name"], a["description"]) for a in data["aspects"]} == {
        a["aspect_id"]: (a["display_name"], a["definition"]) for a in source["aspects"]
    }
    assert client.get(f"{API}/products", params={"category_id": "charger"}).status_code == 422


def test_product_aspects_include_product_name(client):
    data = client.get(f"{API}/products/p_002/aspects").json()["data"]
    assert (data["product_name"], data["category_id"]) == ("Củ sạc GaN 65W (mẫu)", "wired_charger")
