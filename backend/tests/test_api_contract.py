"""Kiểm thử API theo 08_API_Contract và các quy tắc trong tab 06 / 07 của Handoff."""

from collections import Counter
from datetime import timedelta

from sqlalchemy import select

from models import Alert, MartAspectWindow, MartReviewWindow, Product
from tests.conftest import fetch_all

API = "/api/v1"


def test_health_returns_envelope_with_ict_time(client):
    res = client.get(f"{API}/health")
    assert res.status_code == 200
    body = res.json()
    assert body["data"] == {"status": "ok", "service": "anker-si-api", "database": "ok"}
    assert body["meta"]["generated_at"].endswith("+07:00")


def test_overview_numbers_come_from_gold(client, db):
    gold = db.scalars(
        select(MartReviewWindow).where(MartReviewWindow.scope == "all", MartReviewWindow.window_type == "all")
    ).one()
    body = client.get(f"{API}/overview").json()
    data, meta = body["data"], body["meta"]

    assert data["review_count"] == gold.review_count == 41
    assert data["text_review_count"] == gold.text_review_count == 38
    assert data["predicted_count"] == gold.predicted_count == 32
    assert data["predicted_coverage"] == gold.predicted_coverage
    assert data["top_complaints"][0]["aspect_id"] == "thermal_behavior"
    assert meta["prediction_set_id"] == "ps_seed_v2"
    assert meta["data_as_of"] == "2026-11-21T20:30:00+07:00"


def test_overview_without_gold_is_an_error_not_zeros(empty_client):
    res = empty_client.get(f"{API}/overview")
    assert res.status_code == 503
    assert res.json()["error"]["code"] == "GOLD_NOT_READY"


def test_pending_reviews_have_no_sentiment(client):
    items = fetch_all(client, f"{API}/reviews", status="pending")
    assert len(items) == 4
    assert all(item["absa_status"] == "pending" and item["predictions"] == [] for item in items)


def test_empty_text_is_not_applicable(client):
    items = fetch_all(client, f"{API}/reviews", status="not_applicable")
    assert len(items) == 3
    assert all(item["text"] == "" and item["predictions"] == [] for item in items)


def test_edited_review_uses_current_revision(client):
    detail = client.get(f"{API}/reviews/rv_041").json()["data"]
    assert detail["text"].startswith("Sạc ổn nhưng sau 1 tuần")
    assert detail["rating"] == 2
    # Kết quả AI của revision cũ không áp dụng cho nội dung mới
    assert detail["absa_status"] == "pending"
    assert detail["predictions"] == []


def test_reviews_pagination_has_no_overlap(client):
    first = client.get(f"{API}/reviews", params={"limit": 5}).json()["data"]
    second = client.get(f"{API}/reviews", params={"limit": 5, "cursor": first["next_cursor"]}).json()["data"]
    first_ids = {item["review_uid"] for item in first["items"]}
    second_ids = {item["review_uid"] for item in second["items"]}
    assert len(first_ids) == len(second_ids) == 5
    assert first_ids.isdisjoint(second_ids)
    assert len(fetch_all(client, f"{API}/reviews", limit=7)) == 41


def test_aspect_filter_returns_matching_evidence(client):
    items = fetch_all(client, f"{API}/reviews", aspect_id="thermal_behavior", sentiment="negative")
    assert len(items) == 5
    for item in items:
        prediction = next(p for p in item["predictions"] if p["aspect_id"] == "thermal_behavior")
        assert prediction["sentiment"] == "negative"
        assert prediction["evidence_grounded"] and prediction["evidence_text"] in item["text"]


def test_filtered_review_total_across_pages(client):
    url = f"{API}/reviews"
    params = {"aspect_id": "thermal_behavior", "sentiment": "negative", "limit": 2}
    first = client.get(url, params=params).json()["data"]
    second = client.get(url, params={**params, "cursor": first["next_cursor"]}).json()["data"]
    assert len(first["items"]) == len(second["items"]) == 2
    assert first["total_count"] == second["total_count"] == 5
    assert client.get(url, params={**params, "status": "pending"}).json()["data"]["total_count"] == 0


def test_taxonomy_activity_matches_review_drilldown_without_gold(client, db):
    db.query(MartAspectWindow).delete()
    db.query(MartReviewWindow).delete()
    db.commit()
    activity = client.get(f"{API}/taxonomy/activity").json()["data"]
    assert activity["mentions"] and activity["categories"]
    for row in activity["mentions"]:
        filters = {"category_id": row["category_id"], "aspect_id": row["aspect_id"]}
        matches = fetch_all(client, f"{API}/reviews", **filters)
        assert row["mention_count"] == len(matches)
        for sentiment in ("positive", "negative"):
            assert row[f"{sentiment}_count"] == sum(
                any(p["aspect_id"] == row["aspect_id"] and p["sentiment"] == sentiment for p in review["predictions"])
                for review in matches
            )
    for row in activity["categories"]:
        reviews = fetch_all(client, f"{API}/reviews", category_id=row["category_id"])
        assert row["review_count"] == len(reviews)
        assert row["pending_count"] == sum(r["absa_status"] == "pending" for r in reviews)


def test_review_not_found_uses_contract_error_format(client):
    res = client.get(f"{API}/reviews/does-not-exist")
    assert res.status_code == 404
    body = res.json()
    assert body["error"] == {"code": "REVIEW_NOT_FOUND", "message": "Không tìm thấy đánh giá này."}
    assert "generated_at" in body["meta"]


def test_invalid_filters_return_422(client):
    assert client.get(f"{API}/reviews", params={"status": "neutral"}).json()["error"]["code"] == "INVALID_PARAMETER"
    assert client.get(f"{API}/reviews", params={"limit": 0}).status_code == 422
    assert client.get(f"{API}/reviews", params={"cursor": "abc"}).json()["error"]["code"] == "INVALID_CURSOR"
    assert client.get(f"{API}/products", params={"category_id": "laptop"}).status_code == 422
    assert client.get(f"{API}/products/p_001/aspects", params={"window": "month"}).status_code == 422


def test_product_counts_match_review_list(client):
    """T07: số trên trang Products phải khớp với danh sách review của sản phẩm đó."""
    products = fetch_all(client, f"{API}/products")
    assert len(products) == 8
    for product in products:
        reviews = fetch_all(client, f"{API}/reviews", product_uid=product["product_uid"])
        assert product["review_count"] == len(reviews)


def test_product_aspects_null_rate_when_no_mention(client, db):
    body = client.get(f"{API}/products/p_002/aspects", params={"window": "week"}).json()
    items = body["data"]["items"]
    assert body["data"]["window"] == "week"
    assert {item["window_start"] for item in items} == {"2026-10-26", "2026-11-02", "2026-11-09", "2026-11-16"}
    zero = [item for item in items if item["mention_count"] == 0]
    assert zero and all(item["negative_rate"] is None for item in zero)

    thermal = next(i for i in items if i["aspect_id"] == "thermal_behavior" and i["window_start"] == "2026-11-16")
    gold = db.scalars(
        select(MartAspectWindow).where(
            MartAspectWindow.scope == "product",
            MartAspectWindow.product_id == 2,
            MartAspectWindow.window_type == "week",
            MartAspectWindow.aspect_id == "thermal_behavior",
        )
    ).all()
    latest = max(gold, key=lambda row: row.window_start)
    assert (
        (thermal["mention_count"], thermal["negative_count"]) == (latest.mention_count, latest.negative_count) == (3, 3)
    )


def test_aspect_matrix_filters_by_category(client):
    items = client.get(f"{API}/aspects/matrix", params={"category_id": "phone_case"}).json()["data"]["items"]
    assert {item["category_id"] for item in items} == {"phone_case"}
    assert "fit_cutouts" in {item["aspect_id"] for item in items}
    assert "charging_speed" not in {item["aspect_id"] for item in items}


def test_alerts_do_not_flag_small_samples(client):
    """T06: mẫu ít nhưng phàn nàn cao phải ghi 'insufficient_sample', không gắn emerging."""
    items = client.get(f"{API}/alerts").json()["data"]["items"]
    emerging = [item for item in items if item["status"] == "emerging"]
    assert [(i["category_id"], i["aspect_id"]) for i in emerging] == [("wired_charger", "thermal_behavior")]
    assert all(item["support_n"] >= 4 for item in emerging)
    assert all(item["support_n"] < 4 for item in items if item["status"] == "insufficient_sample")


def test_alerts_paginate_with_cursor(client):
    """Đi từng trang 1 cảnh báo phải ra đúng tập cảnh báo của một lần lấy, cùng thứ tự, không lặp hay sót."""
    whole = client.get(f"{API}/alerts", params={"limit": 100}).json()["data"]
    assert whole["next_cursor"] is None
    assert len(whole["items"]) >= 2

    first = client.get(f"{API}/alerts", params={"limit": 1}).json()["data"]
    assert len(first["items"]) == 1 and first["next_cursor"]
    paged = fetch_all(client, f"{API}/alerts", limit=1)
    assert [a["alert_id"] for a in paged] == [a["alert_id"] for a in whole["items"]]

    bad = client.get(f"{API}/alerts", params={"cursor": "khong-hop-le"})
    assert bad.status_code == 422 and bad.json()["error"]["code"] == "INVALID_CURSOR"


def test_alerts_filter_count_and_sort_without_downloading_all_pages(client, db):
    sample = db.scalars(select(Alert)).first()
    product = db.scalars(select(Product)).first()
    for index in range(205):
        db.add(
            Alert(
                window_type="28d" if index % 2 else "week",
                window_start=sample.window_start + timedelta(weeks=index + 1),
                scope="product",
                category_id=product.category_id,
                product_id=product.product_id,
                aspect_id=sample.aspect_id,
                prediction_set_id=sample.prediction_set_id,
                support_n=index + 1,
                negative_count=index % 7 + 1,
                negative_rate=0.25,
                baseline_rate=None,
                status=("emerging", "watch", "insufficient_sample")[index % 3],
                reason="Pagination regression",
                data_as_of=sample.data_as_of,
                run_id=sample.run_id,
            )
        )
    db.commit()
    expected = db.scalars(select(Alert).where(Alert.prediction_set_id == sample.prediction_set_id)).all()
    first = client.get(f"{API}/alerts", params={"limit": 25}).json()["data"]
    assert len(first["items"]) == 25 and first["next_cursor"]
    assert first["total_count"] == len(expected) > 200
    assert first["status_counts"] == dict(Counter(row.status for row in expected))
    assert len({a["alert_id"] for a in fetch_all(client, f"{API}/alerts", limit=100)}) == len(expected)

    for scope in ("category", "product"):
        scoped = [row for row in expected if row.scope == scope]
        response = client.get(f"{API}/alerts", params={"scope": scope, "limit": 1}).json()["data"]
        assert response["total_count"] == len(scoped)
        assert response["status_counts"] == {
            status: sum(row.status == status for row in scoped)
            for status in ("emerging", "watch", "insufficient_sample")
        }
        paged = fetch_all(client, f"{API}/alerts", scope=scope, limit=100)
        assert {row["alert_id"] for row in paged} == {row.alert_id for row in scoped}
        assert all((row["product_uid"] is not None) == (scope == "product") for row in paged)

    for window in ("week", "28d"):
        params = {
            "scope": "product",
            "category_id": product.category_id,
            "product_uid": f"p_{product.product_id}",
            "window": window,
        }
        matching = [row for row in expected if row.product_id == product.product_id and row.window_type == window]
        for status in ("emerging", "watch", "insufficient_sample"):
            filtered = [row for row in matching if row.status == status]
            response = client.get(f"{API}/alerts", params={**params, "status": status, "limit": 1}).json()["data"]
            assert response["total_count"] == len(filtered)
            assert response["status_counts"] == dict(Counter(row.status for row in matching))
            assert len(response["items"]) == min(1, len(filtered))
            assert all(item["product_name"] == product.product_name for item in response["items"])
        for direction in ("asc", "desc"):
            response = client.get(
                f"{API}/alerts", params={**params, "sort": "support_n", "direction": direction, "limit": 2}
            ).json()["data"]
            counts = sorted((row.support_n for row in matching), reverse=direction == "desc")
            assert [item["support_n"] for item in response["items"]] == counts[:2]
        for sort in (
            "status",
            "aspect",
            "category",
            "product",
            "window_start",
            "negative_count",
            "negative_rate",
            "baseline",
        ):
            response = client.get(f"{API}/alerts", params={**params, "sort": sort, "limit": 1})
            assert response.status_code == 200
            assert response.json()["data"]["total_count"] == len(matching)

    for params in (
        {"status": "other"},
        {"window": "month"},
        {"sort": "unknown"},
        {"direction": "other"},
        {"scope": "all"},
        {"exclude_status": "other"},
    ):
        assert client.get(f"{API}/alerts", params=params).status_code == 422


def test_empty_alerts_have_zero_summary(empty_client):
    data = empty_client.get(f"{API}/alerts").json()["data"]
    assert data == {
        "items": [],
        "next_cursor": None,
        "total_count": 0,
        "status_counts": {"emerging": 0, "watch": 0, "insufficient_sample": 0},
        "priority_counts": {"urgent": 0, "act": 0, "watch": 0, "insufficient": 0},
    }


def test_alert_priorities_excess_and_default_order(client, db):
    sample = db.scalars(select(Alert)).first()
    product = db.scalars(select(Product)).first()
    db.query(Alert).delete()

    def make(
        name, status="emerging", aspect="charging_speed", support=20, negatives=10, baseline=0.3, window="week", days=0
    ):
        row = Alert(
            window_type=window,
            window_start=sample.window_start + timedelta(days=days),
            scope="product",
            category_id=product.category_id,
            product_id=product.product_id,
            aspect_id=aspect,
            prediction_set_id=sample.prediction_set_id,
            support_n=support,
            negative_count=negatives,
            negative_rate=negatives / support,
            baseline_rate=baseline,
            status=status,
            reason=name,
            data_as_of=sample.data_as_of,
            run_id=sample.run_id,
        )
        db.add(row)
        return row

    urgent = make("urgent", aspect="safety_hazard", support=4, negatives=3, baseline=0, days=-60)
    urgent_null = make("urgent_null", aspect="safety_hazard", support=2, negatives=1, baseline=None, days=-30)
    act_large = make("act_large", support=200, negatives=100, baseline=0, days=30)
    act_28d = make("act_28d", window="28d", days=-20)
    act_week = make("act_week", days=10)
    act_tied = make("act_tied", aspect="durability", days=10)
    rounding = make("rounding", support=10, negatives=4, baseline=0.15, days=20)
    watch = make("watch", status="watch", negatives=2, baseline=0, days=90)
    watch_safety = make("watch_safety", status="watch", aspect="safety_hazard", negatives=1, baseline=0, days=90)
    insufficient = make("insufficient", status="insufficient_sample", negatives=1, baseline=0.5, days=100)
    db.commit()

    data = client.get(f"{API}/alerts", params={"scope": "product", "limit": 100}).json()["data"]
    expected = [
        urgent,
        urgent_null,
        act_large,
        act_28d,
        act_week,
        act_tied,
        rounding,
        watch,
        watch_safety,
        insufficient,
    ]
    assert [item["alert_id"] for item in data["items"]] == [row.alert_id for row in expected]
    assert data["priority_counts"] == {"urgent": 2, "act": 5, "watch": 2, "insufficient": 1}
    assert data["status_counts"] == {"emerging": 7, "watch": 2, "insufficient_sample": 1}
    assert [item["priority"] for item in data["items"]] == [
        "urgent",
        "urgent",
        *(["act"] * 5),
        "watch",
        "watch",
        "insufficient",
    ]
    assert [item["excess_negatives"] for item in data["items"]] == [3, 1, 100, 4, 4, 4, 2, 2, 1, 0]
    assert [item["alert_id"] for item in fetch_all(client, f"{API}/alerts", scope="product", limit=2)] == [
        row.alert_id for row in expected
    ]

    actionable = client.get(
        f"{API}/alerts", params={"scope": "product", "exclude_status": "insufficient_sample"}
    ).json()["data"]
    assert actionable["total_count"] == 9
    assert all(item["priority"] != "insufficient" for item in actionable["items"])
    assert actionable["priority_counts"] == data["priority_counts"]
    emerging = client.get(f"{API}/alerts", params={"scope": "product", "status": "emerging"}).json()["data"]
    assert emerging["total_count"] == 7
    assert all(item["priority"] in ("urgent", "act") for item in emerging["items"])
    excluded = client.get(f"{API}/alerts", params={"status": "emerging", "exclude_status": "emerging"}).json()["data"]
    assert excluded["total_count"] == 0 and excluded["items"] == []


def test_freshness_pending_count(client):
    data = client.get(f"{API}/system/freshness").json()["data"]
    assert data["pending_count"] == 4
    assert data["data_as_of"] == "2026-11-21T20:30:00+07:00"
    assert data["last_ingested_at"].endswith("+07:00")
