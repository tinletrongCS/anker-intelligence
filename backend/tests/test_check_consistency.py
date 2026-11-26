"""Script đối soát T07 phải: khớp hoàn toàn khi API đọc đúng Gold, và chỉ ra chỗ lệch khi API sai."""

from scripts.check_consistency import render_markdown, run_checks, same


def _fetch(client):
    def fetch(path, params=None):
        query = {k: v for k, v in (params or {}).items() if v not in (None, "")}
        return client.get(f"/api/v1{path}", params=query).json()

    return fetch


def _run(fetch, db):
    return run_checks(fetch, db, base_url="testclient", db_host="test-db", sample=50)


def test_seeded_api_matches_gold(client, db):
    report = _run(_fetch(client), db)
    assert report.ok, render_markdown(report)
    assert report.prediction_set_id == "ps_seed_v2"
    assert sum(c.compared for c in report.checks) > 200
    markdown = render_markdown(report)
    assert "KHỚP toàn bộ" in markdown
    assert "Nhãn AI và bằng chứng" in markdown


def test_reports_api_value_that_differs_from_gold(client, db):
    real = _fetch(client)

    def tampered(path, params=None):
        body = real(path, params)
        if path == "/overview" and not (params or {}).get("category_id"):
            body["data"]["review_count"] += 1
        if path == "/products":
            body["data"]["items"][0]["predicted_coverage"] = 0.5
        return body

    report = _run(tampered, db)
    failing = {c.name: c.problems for c in report.checks if not c.ok}
    assert not report.ok
    assert any("review_count" in p for p in failing["Tổng quan (toàn bộ)"])
    assert any("predicted_coverage" in p for p in failing["Sản phẩm"])
    assert "LỆCH" in render_markdown(report)


def test_flags_evidence_that_is_not_in_the_review(client, db):
    real = _fetch(client)

    def tampered(path, params=None):
        body = real(path, params)
        if path.startswith("/reviews/") and body["data"]["predictions"]:
            body["data"]["predictions"][0]["evidence_text"] = "không hề có trong review"
        return body

    report = _run(tampered, db)
    evidence = next(c for c in report.checks if c.name.startswith("Nhãn AI"))
    assert any("không có trong review" in p for p in evidence.problems)


def test_missing_prediction_set_is_reported_not_crashed(empty_client, session_factory):
    with session_factory() as db:
        report = _run(_fetch(empty_client), db)
    assert not report.ok
    assert "prediction set" in render_markdown(report)


def test_value_comparison_rules():
    assert same(None, None) and not same(None, 0)
    assert same(0.1 + 0.2, 0.3)
    assert not same(41, 42)
    assert same(True, 1)
