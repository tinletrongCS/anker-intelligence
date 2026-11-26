"""Đối soát T07: số liệu API (cũng là số hiện trên dashboard) phải bằng đúng bảng Gold trong PostgreSQL.

Script gọi API qua HTTP và đọc thẳng database bằng SQL thuần, KHÔNG dùng repository của backend,
nên bắt được cả lỗi ở tầng API. Script chỉ ĐỌC, không ghi gì vào database.

Chạy trong thư mục backend/. API và DATABASE_URL phải trỏ tới CÙNG một database:

    python -m scripts.check_consistency
    python -m scripts.check_consistency --base-url https://<api>.onrender.com/api/v1 --out ../evidence/t07.md

Mã thoát: 0 = mọi mục khớp · 1 = có mục lệch hoặc API trả lỗi · 2 = không gọi được API.
Phần "Thông tin thêm" (Gold so với dữ liệu thô) không làm script thất bại, vì Gold chỉ cập nhật khi job R2 chạy.
"""

import argparse
import json
import math
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path

from sqlalchemy import bindparam, text
from sqlalchemy.orm import Session

from core.config import settings
from core.ids import PRODUCT_PREFIX, REVIEW_PREFIX, decode_uid, encode_uid
from core.taxonomy import CATEGORY_ASPECTS
from core.timeutils import to_ict_iso, utc_now

Fetch = Callable[[str, dict | None], dict]

REVIEW_FIELDS = (
    "review_count",
    "text_review_count",
    "predicted_count",
    "pending_count",
    "error_count",
    "predicted_coverage",
)
MAX_PROBLEMS_SHOWN = 20


# ---------------------------------------------------------------------------
# So sánh giá trị
# ---------------------------------------------------------------------------
def _instant(value) -> datetime | None:
    """Đưa datetime (PostgreSQL), chuỗi ISO (API) hoặc chuỗi SQLite về cùng một mốc thời gian UTC."""
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value if value.tzinfo else value.replace(tzinfo=UTC)


def _day(value) -> str | None:
    if value is None:
        return None
    return value.isoformat() if isinstance(value, date) else str(value)[:10]


def same(api_value, db_value) -> bool:
    if api_value is None or db_value is None:
        return api_value is None and db_value is None
    if isinstance(db_value, bool) or isinstance(api_value, bool):
        return bool(api_value) == bool(db_value)
    if isinstance(api_value, int | float) and isinstance(db_value, int | float):
        if isinstance(api_value, int) and isinstance(db_value, int):
            return api_value == db_value
        return math.isclose(float(api_value), float(db_value), rel_tol=1e-9, abs_tol=1e-12)
    return api_value == db_value


def _show(value) -> str:
    return "null" if value is None else repr(value)


# ---------------------------------------------------------------------------
# Kết quả
# ---------------------------------------------------------------------------
@dataclass
class Check:
    name: str
    compared: int = 0
    problems: list[str] = field(default_factory=list)

    def expect(self, label: str, api_value, db_value) -> None:
        self.compared += 1
        if not same(api_value, db_value):
            self.problems.append(f"{label}: API={_show(api_value)} · DB={_show(db_value)}")

    def expect_time(self, label: str, api_value, db_value) -> None:
        """API làm tròn đến giây nên cho phép lệch dưới 1 giây."""
        self.compared += 1
        a, b = _instant(api_value), _instant(db_value)
        if (a is None) != (b is None) or (a and b and abs((a - b).total_seconds()) >= 1):
            self.problems.append(f"{label}: API={_show(api_value)} · DB={_show(db_value)}")

    def fail(self, message: str) -> None:
        self.compared += 1
        self.problems.append(message)

    @property
    def ok(self) -> bool:
        return not self.problems


@dataclass
class Report:
    base_url: str
    db_host: str
    prediction_set_id: str | None = None
    data_as_of: str | None = None
    checks: list[Check] = field(default_factory=list)
    info: list[str] = field(default_factory=list)
    generated_at: datetime = field(default_factory=utc_now)

    def check(self, name: str) -> Check:
        item = Check(name)
        self.checks.append(item)
        return item

    @property
    def ok(self) -> bool:
        return bool(self.checks) and all(c.ok for c in self.checks)


# ---------------------------------------------------------------------------
# Đọc API và database
# ---------------------------------------------------------------------------
def http_fetcher(base_url: str, timeout: float = 60) -> Fetch:
    """Trả hàm GET tới API. Lỗi HTTP vẫn trả body JSON để đọc mã lỗi theo API Contract."""
    base = base_url.rstrip("/")

    def fetch(path: str, params: dict | None = None) -> dict:
        query = urllib.parse.urlencode({k: v for k, v in (params or {}).items() if v not in (None, "")})
        url = f"{base}{path}" + (f"?{query}" if query else "")
        request = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "consistency-check"})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            body = error.read().decode("utf-8", "replace")
            try:
                return json.loads(body)
            except json.JSONDecodeError:
                return {"error": {"code": f"HTTP_{error.code}", "message": body[:200]}}

    return fetch


def _api(check: Check, fetch: Fetch, path: str, params: dict | None = None) -> dict | None:
    body = fetch(path, params)
    if "error" in body:
        error = body["error"]
        check.fail(f"{path} {params or ''}: API trả lỗi {error.get('code')} ({error.get('message')})")
        return None
    return body


def _api_all(check: Check, fetch: Fetch, path: str, params: dict | None = None) -> list[dict] | None:
    """Đi hết các trang của endpoint có cursor."""
    items: list[dict] = []
    cursor = None
    while True:
        body = _api(check, fetch, path, {**(params or {}), "limit": 100, "cursor": cursor})
        if body is None:
            return None
        items += body["data"]["items"]
        cursor = body["data"]["next_cursor"]
        if not cursor:
            return items


def _rows(db: Session, sql: str, **params) -> list[dict]:
    statement = text(sql)
    if "categories" in params:
        statement = statement.bindparams(bindparam("categories", expanding=True))
    return [dict(row) for row in db.execute(statement, params).mappings().all()]


def _scope(category_id: str | None) -> tuple[str, dict]:
    """Điều kiện phạm vi Gold: toàn bộ (scope 'all') hoặc một ngành (scope 'category')."""
    if category_id:
        return "scope = 'category' AND category_id = :category", {"category": category_id}
    return "scope = 'all'", {}


def _review_window(db: Session, ps: str, category_id: str | None) -> dict | None:
    scope, params = _scope(category_id)
    rows = _rows(
        db,
        f"""SELECT {", ".join(REVIEW_FIELDS)}, data_as_of FROM mart_review_window
            WHERE prediction_set_id = :ps AND window_type = 'all' AND {scope}""",
        ps=ps,
        **params,
    )
    return rows[0] if rows else None


def _top_complaints(db: Session, ps: str, category_id: str | None) -> list[tuple]:
    scope, params = _scope(category_id)
    rows = _rows(
        db,
        f"""SELECT aspect_id, negative_count, mention_count FROM mart_aspect_window
            WHERE prediction_set_id = :ps AND window_type = 'all' AND {scope} AND negative_count > 0
            ORDER BY negative_count DESC, mention_count DESC, aspect_id LIMIT :n""",
        ps=ps,
        n=settings.TOP_COMPLAINTS_LIMIT,
        **params,
    )
    return [(r["aspect_id"], r["negative_count"], r["mention_count"]) for r in rows]


# ---------------------------------------------------------------------------
# Các mục đối soát
# ---------------------------------------------------------------------------
def run_checks(fetch: Fetch, db: Session, base_url: str, db_host: str, sample: int = 20) -> Report:
    report = Report(base_url=base_url, db_host=db_host)
    categories = list(CATEGORY_ASPECTS)

    # 0. API và script có đọc cùng một database không (nếu lệch thì mọi mục sau đều vô nghĩa)
    check = report.check("API và script đọc cùng database")
    freshness = _api(check, fetch, "/system/freshness")
    if freshness is None:
        return report
    db_last = _rows(
        db,
        """SELECT max(rr.ingested_at) AS last FROM review_revision rr JOIN review r ON r.review_id = rr.review_id
           WHERE r.category_id IN :categories""",
        categories=categories,
    )[0]["last"]
    check.expect_time("review mới nhất nhận lúc", freshness["data"]["last_ingested_at"], db_last)

    # 1. Phiên bản AI
    check = report.check("Phiên bản AI (prediction set) đang dùng")
    ps = freshness["meta"]["prediction_set_id"]
    report.prediction_set_id = ps
    active = _rows(db, "SELECT prediction_set_id, taxonomy_version FROM prediction_set WHERE is_active")
    if ps is None:
        detail = ", ".join(f"{r['prediction_set_id']} ({r['taxonomy_version']})" for r in active) or "không có"
        check.fail(
            "API không có prediction set hợp lệ cho taxonomy hiện tại. "
            f"Prediction set active trong DB: {detail}. Cần đăng ký prediction set đúng taxonomy rồi chạy lại."
        )
        return report
    if active:
        check.expect("prediction set active", ps, active[0]["prediction_set_id"])
    else:
        report.info.append(f"Không có prediction set active; API dùng giá trị mặc định `{ps}` từ cấu hình.")

    # 2. Tổng quan toàn bộ
    check = report.check("Tổng quan (toàn bộ)")
    gold = _review_window(db, ps, None)
    body = fetch("/overview", None)
    if gold is None:
        code = body.get("error", {}).get("code")
        check.expect("chưa có Gold → API phải báo GOLD_NOT_READY", code, "GOLD_NOT_READY")
        report.info.append(f"Chưa có Gold cho `{ps}`; các mục KPI còn lại được bỏ qua.")
        return report
    if "error" in body:
        check.fail(f"/overview: API trả lỗi {body['error'].get('code')} dù DB đã có Gold")
        return report
    report.data_as_of = to_ict_iso(_instant(gold["data_as_of"]))
    for name in REVIEW_FIELDS:
        check.expect(name, body["data"][name], gold[name])
    check.expect_time("meta.data_as_of", body["meta"]["data_as_of"], gold["data_as_of"])

    # 3. Tổng quan theo từng ngành
    check = report.check("Tổng quan theo nhóm sản phẩm")
    gold_categories = [
        r["category_id"]
        for r in _rows(
            db,
            """SELECT DISTINCT category_id FROM mart_review_window
               WHERE prediction_set_id = :ps AND window_type = 'all' AND scope = 'category' ORDER BY 1""",
            ps=ps,
        )
    ]
    outside = sorted(set(gold_categories) - set(categories))
    if outside:
        report.info.append(f"Gold có nhóm ngoài taxonomy hiện tại (API không hiển thị): {', '.join(outside)}.")
    for category in [c for c in gold_categories if c in categories]:
        body = _api(check, fetch, "/overview", {"category_id": category})
        if body is None:
            continue
        row = _review_window(db, ps, category)
        for name in REVIEW_FIELDS:
            check.expect(f"{category}.{name}", body["data"][name], row[name])

    # 4. Khía cạnh bị chê nhiều nhất
    check = report.check("Khía cạnh bị chê nhiều nhất")
    for category in [None, *[c for c in gold_categories if c in categories]]:
        body = _api(check, fetch, "/overview", {"category_id": category} if category else None)
        if body is None:
            continue
        api_top = [(t["aspect_id"], t["negative_count"], t["mention_count"]) for t in body["data"]["top_complaints"]]
        check.expect(f"top_complaints[{category or 'toàn bộ'}]", api_top, _top_complaints(db, ps, category))

    # 5. Ma trận nhóm sản phẩm × khía cạnh
    check = report.check("Ma trận nhóm sản phẩm × khía cạnh")
    body = _api(check, fetch, "/aspects/matrix")
    if body is not None:
        api_cells = {(i["category_id"], i["aspect_id"]): i for i in body["data"]["items"]}
        db_cells = {
            (r["category_id"], r["aspect_id"]): r
            for r in _rows(
                db,
                """SELECT category_id, aspect_id, mention_count, negative_count, negative_rate FROM mart_aspect_window
                   WHERE prediction_set_id = :ps AND window_type = 'all' AND scope = 'category'""",
                ps=ps,
            )
        }
        check.expect("số ô", len(api_cells), len(db_cells))
        for key in sorted(api_cells.keys() & db_cells.keys()):
            for name in ("mention_count", "negative_count", "negative_rate"):
                check.expect(f"{key[0]}×{key[1]}.{name}", api_cells[key][name], db_cells[key][name])

    # 6. Sản phẩm
    check = report.check("Sản phẩm")
    api_products = _api_all(check, fetch, "/products")
    if api_products is not None:
        db_products = {
            encode_uid(PRODUCT_PREFIX, r["product_id"]): r
            for r in _rows(
                db,
                """SELECT p.product_id, m.review_count, m.text_review_count, m.predicted_coverage
                   FROM dim_product p
                   LEFT JOIN mart_review_window m ON m.product_id = p.product_id AND m.window_type = 'all'
                        AND m.scope = 'product' AND m.prediction_set_id = :ps
                   WHERE p.category_id IN :categories""",
                ps=ps,
                categories=categories,
            )
        }
        api_by_uid = {p["product_uid"]: p for p in api_products}
        check.expect("số sản phẩm", len(api_by_uid), len(db_products))
        for uid in sorted(api_by_uid.keys() & db_products.keys()):
            for name in ("review_count", "text_review_count", "predicted_coverage"):
                check.expect(f"{uid}.{name}", api_by_uid[uid][name], db_products[uid][name])

    # 7. Xu hướng số review
    check = report.check("Xu hướng số review (tuần, 28 ngày)")
    for window in ("week", "28d"):
        body = _api(check, fetch, "/trends/reviews", {"window": window})
        if body is None:
            continue
        api_items = {i["window_start"]: i for i in body["data"]["items"]}
        db_items = {
            _day(r["window_start"]): r
            for r in _rows(
                db,
                f"""SELECT window_start, {", ".join(REVIEW_FIELDS)} FROM mart_review_window
                    WHERE prediction_set_id = :ps AND window_type = :w AND scope = 'all'""",
                ps=ps,
                w=window,
            )
        }
        check.expect(f"{window}: số kỳ", sorted(api_items), sorted(db_items))
        for start in sorted(api_items.keys() & db_items.keys()):
            for name in REVIEW_FIELDS:
                check.expect(f"{window} {start}.{name}", api_items[start][name], db_items[start][name])

    # 8. Cảnh báo
    check = report.check("Cảnh báo phàn nàn")
    body = _api(check, fetch, "/alerts", {"limit": 100})
    if body is not None:
        db_alerts = {
            r["alert_id"]: r
            for r in _rows(
                db,
                """SELECT alert_id, status, support_n, negative_count, negative_rate, baseline_rate FROM alert
                   WHERE prediction_set_id = :ps""",
                ps=ps,
            )
        }
        api_alerts = {a["alert_id"]: a for a in body["data"]["items"]}
        if len(db_alerts) > 100:
            report.info.append(f"DB có {len(db_alerts)} cảnh báo; API trả tối đa 100 nên chỉ so 100 mục đầu.")
        else:
            check.expect(
                "số cảnh báo theo trạng thái",
                dict(Counter(a["status"] for a in api_alerts.values())),
                dict(Counter(a["status"] for a in db_alerts.values())),
            )
        for alert_id in sorted(api_alerts.keys() & db_alerts.keys()):
            api_alert, db_alert = api_alerts[alert_id], db_alerts[alert_id]
            check.expect(f"#{alert_id}.status", api_alert["status"], db_alert["status"])
            check.expect(f"#{alert_id}.support_n", api_alert["support_n"], db_alert["support_n"])
            check.expect(f"#{alert_id}.negative_rate", api_alert["negative_rate"], db_alert["negative_rate"])
            check.expect(f"#{alert_id}.baseline", api_alert["baseline"], db_alert["baseline_rate"])

    # 9. Nhãn AI và bằng chứng của từng review truy về được DB
    check = report.check(f"Nhãn AI và bằng chứng ({sample} review đã phân tích)")
    body = _api(check, fetch, "/reviews", {"status": "ok", "limit": sample})
    for item in (body or {"data": {"items": []}})["data"]["items"]:
        uid = item["review_uid"]
        detail = _api(check, fetch, f"/reviews/{uid}")
        if detail is None:
            continue
        db_labels = sorted(
            (r["aspect_id"], r["sentiment"], r["evidence_text"], bool(r["evidence_grounded"]))
            for r in _rows(
                db,
                """SELECT a.aspect_id, a.sentiment, a.evidence_text, a.evidence_grounded
                   FROM review r
                   JOIN absa_prediction ap ON ap.revision_id = r.current_revision_id AND ap.prediction_set_id = :ps
                   JOIN absa_aspect a ON a.prediction_id = ap.prediction_id
                   WHERE r.review_id = :id""",
                ps=ps,
                id=decode_uid(REVIEW_PREFIX, uid),
            )
        )
        predictions = detail["data"]["predictions"]
        api_labels = sorted(
            (p["aspect_id"], p["sentiment"], p["evidence_text"], p["evidence_grounded"]) for p in predictions
        )
        check.expect(f"{uid} nhãn", api_labels, db_labels)
        for p in predictions:
            if p["evidence_grounded"] and p["evidence_text"] not in (detail["data"]["text"] or ""):
                check.fail(
                    f"{uid}: bằng chứng '{p['evidence_text']}' được đánh dấu grounded nhưng không có trong review"
                )

    # 10. Review chưa phân tích không được có nhãn (pending ≠ neutral)
    check = report.check("Review đang chờ AI không có nhãn")
    body = _api(check, fetch, "/reviews", {"status": "pending", "limit": sample})
    for item in (body or {"data": {"items": []}})["data"]["items"]:
        check.expect(f"{item['review_uid']} predictions", item["predictions"], [])

    # Thông tin thêm: Gold so với dữ liệu thô (không tính là lỗi)
    raw_reviews = _rows(db, "SELECT count(*) AS n FROM review WHERE category_id IN :categories", categories=categories)
    if raw_reviews[0]["n"] != gold["review_count"]:
        report.info.append(
            f"Dữ liệu thô có {raw_reviews[0]['n']} review, Gold tính {gold['review_count']}: "
            "Gold cũ hơn dữ liệu mới, cần chạy lại job Gold của R2."
        )
    if freshness["data"]["pending_count"] != gold["pending_count"]:
        report.info.append(
            f"Đang chờ AI (đếm trực tiếp): {freshness['data']['pending_count']}; trong Gold: {gold['pending_count']}."
        )
    return report


# ---------------------------------------------------------------------------
# Báo cáo Markdown
# ---------------------------------------------------------------------------
def render_markdown(report: Report) -> str:
    total = sum(c.compared for c in report.checks)
    failing = [c for c in report.checks if not c.ok]
    verdict = (
        f"KHỚP toàn bộ ({total} phép so)"
        if report.ok
        else f"LỆCH ở {len(failing)}/{len(report.checks)} mục ({total} phép so)"
    )
    lines = [
        "# Đối soát T07: UI = API = Gold",
        "",
        "| Mục | Giá trị |",
        "|---|---|",
        f"| Thời điểm chạy | {to_ict_iso(report.generated_at)} |",
        f"| API | `{report.base_url}` |",
        f"| Database | `{report.db_host}` |",
        f"| Phiên bản AI | `{report.prediction_set_id or '—'}` |",
        f"| Gold cập nhật đến | {report.data_as_of or '—'} |",
        f"| **Kết quả** | **{verdict}** |",
        "",
        "## Kết quả từng mục",
        "",
        "| Mục kiểm tra | Số phép so | Kết quả |",
        "|---|---:|---|",
    ]
    lines += [
        f"| {c.name} | {c.compared} | {'Khớp' if c.ok else f'**Lệch ({len(c.problems)})**'} |" for c in report.checks
    ]
    if failing:
        lines += ["", "## Chi tiết chỗ lệch", ""]
        for c in failing:
            lines += [f"### {c.name}", ""]
            lines += [f"- {p}" for p in c.problems[:MAX_PROBLEMS_SHOWN]]
            if len(c.problems) > MAX_PROBLEMS_SHOWN:
                lines.append(f"- … và {len(c.problems) - MAX_PROBLEMS_SHOWN} chỗ khác")
            lines.append("")
    if report.info:
        lines += ["", "## Thông tin thêm (không tính là lỗi)", ""] + [f"- {i}" for i in report.info]
    return "\n".join(lines) + "\n"


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", default="http://localhost:8000/api/v1", help="địa chỉ API, gồm cả /api/v1")
    parser.add_argument("--out", type=Path, help="ghi thêm báo cáo Markdown ra file này")
    parser.add_argument("--sample", type=int, default=20, help="số review lấy mẫu để đối soát nhãn AI")
    args = parser.parse_args()

    from database import SessionLocal, engine  # import muộn để test không cần DATABASE_URL thật

    with SessionLocal() as db:
        if engine.dialect.name == "postgresql":
            db.execute(text("SET TRANSACTION READ ONLY"))
        try:
            report = run_checks(http_fetcher(args.base_url), db, args.base_url, engine.url.host or "local", args.sample)
        except urllib.error.URLError as error:
            print(f"Không gọi được API {args.base_url}: {error.reason}", file=sys.stderr)
            return 2

    markdown = render_markdown(report)
    print(markdown)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(markdown, encoding="utf-8")
        print(f"Đã ghi báo cáo vào {args.out}")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
