"""Gold GIẢ LẬP cho dữ liệu seed, chỉ để API và giao diện có số liệu khi dev.

Số liệu chính thức do Spark job của R2 tính (E03/E04) và đối chiếu với Polars oracle (E01).
Các định nghĩa dưới đây là ĐỀ XUẤT để R2 xác nhận hoặc sửa:
  - tuần bắt đầu thứ Hai theo giờ +07:00, dựa trên review_created_at
  - '28d' = 4 tuần liên tiếp kết thúc ở tuần đang xét; window_start = ngày đầu khoảng
  - negative_count chỉ đếm sentiment 'negative' (chưa đếm 'mixed')
  - mention/negative chỉ tính trên review có status ok; review pending/lỗi vẫn vào mẫu số text_review_count
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from core.timeutils import to_ict
from models import (
    AbsaAspect,
    AbsaPrediction,
    Alert,
    Aspect,
    AspectApplicability,
    MartAspectWindow,
    MartReviewWindow,
    Review,
    ReviewRevision,
)

MIN_SUPPORT = 4  # dưới ngưỡng này chỉ ghi 'insufficient_sample', không gắn cảnh báo
EMERGING_DELTA = 0.2  # tỷ lệ chê cao hơn baseline từ 20 điểm phần trăm thì gắn 'emerging'
ERROR_STATUSES = {"invalid_output", "model_error"}


@dataclass
class _Record:
    product_id: int
    category_id: str
    day: date | None
    has_text: bool
    status: str | None  # None = pending
    aspects: dict[str, str]  # aspect_id -> sentiment (chỉ khi status ok)


def _rate(numerator: int, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


def _week_start(day: date) -> date:
    return day - timedelta(days=day.weekday())


def _load(db: Session, prediction_set_id: str) -> tuple[list[_Record], datetime | None]:
    stmt = (
        select(
            Review.product_id,
            Review.category_id,
            Review.review_created_at,
            ReviewRevision.has_text,
            ReviewRevision.fetched_at,
            AbsaPrediction.prediction_id,
            AbsaPrediction.status,
        )
        .join(ReviewRevision, ReviewRevision.revision_id == Review.current_revision_id)
        .outerjoin(
            AbsaPrediction,
            and_(
                AbsaPrediction.revision_id == ReviewRevision.revision_id,
                AbsaPrediction.prediction_set_id == prediction_set_id,
            ),
        )
    )
    rows = db.execute(stmt).all()
    ok_ids = [row.prediction_id for row in rows if row.status == "ok"]
    sentiments: dict[int, dict[str, str]] = defaultdict(dict)
    if ok_ids:
        for aspect in db.scalars(select(AbsaAspect).where(AbsaAspect.prediction_id.in_(ok_ids))):
            sentiments[aspect.prediction_id][aspect.aspect_id] = aspect.sentiment

    records = [
        _Record(
            product_id=row.product_id,
            category_id=row.category_id,
            day=to_ict(row.review_created_at).date() if row.review_created_at else None,
            has_text=bool(row.has_text),
            status=row.status,
            aspects=dict(sentiments.get(row.prediction_id, {})) if row.status == "ok" else {},
        )
        for row in rows
    ]
    data_as_of = max((row.fetched_at for row in rows), default=None)
    return records, data_as_of


def build_fake_gold(db: Session, prediction_set_id: str, run_id: int) -> dict:
    records, data_as_of = _load(db, prediction_set_id)
    if not records:
        return {"rows": 0, "alerts": 0, "data_as_of": None}

    all_aspects = sorted(db.scalars(select(Aspect.aspect_id)))
    applicable: dict[str, list[str]] = defaultdict(list)
    for row in db.scalars(select(AspectApplicability).where(AspectApplicability.applicable.is_(True))):
        applicable[row.category_id].append(row.aspect_id)

    weeks = sorted({_week_start(r.day) for r in records if r.day})
    windows: list[tuple[str, date | None, date | None, date | None]] = [("all", None, None, None)]
    for week in weeks:
        windows.append(("week", week, week, week + timedelta(days=7)))
        start = week - timedelta(days=21)
        windows.append(("28d", start, start, week + timedelta(days=7)))

    scopes: list[tuple[str, str | None, int | None]] = [("all", None, None)]
    scopes += [("category", c, None) for c in sorted({r.category_id for r in records})]
    scopes += [("product", c, p) for c, p in sorted({(r.category_id, r.product_id) for r in records})]

    rows_written = 0
    weekly: dict[tuple[str, str], dict[date, tuple[int, int]]] = defaultdict(dict)
    common = {"prediction_set_id": prediction_set_id, "data_as_of": data_as_of, "run_id": run_id}

    for window_type, window_start, lo, hi in windows:
        in_window = [r for r in records if lo is None or (r.day is not None and lo <= r.day < hi)]
        for scope, category_id, product_id in scopes:
            subset = [
                r
                for r in in_window
                if (category_id is None or r.category_id == category_id)
                and (product_id is None or r.product_id == product_id)
            ]
            if not subset:
                continue
            text_n = sum(r.has_text for r in subset)
            ok = [r for r in subset if r.has_text and r.status == "ok"]
            keys = {
                "window_type": window_type,
                "window_start": window_start,
                "scope": scope,
                "category_id": category_id,
                "product_id": product_id,
            }
            db.add(
                MartReviewWindow(
                    **keys,
                    **common,
                    review_count=len(subset),
                    text_review_count=text_n,
                    predicted_count=len(ok),
                    pending_count=sum(r.has_text and r.status is None for r in subset),
                    error_count=sum(r.has_text and r.status in ERROR_STATUSES for r in subset),
                    predicted_coverage=_rate(len(ok), text_n),
                )
            )
            rows_written += 1

            aspect_ids = all_aspects if scope == "all" else sorted(applicable[category_id])
            for aspect_id in aspect_ids:
                mention = sum(aspect_id in r.aspects for r in ok)
                negative = sum(r.aspects.get(aspect_id) == "negative" for r in ok)
                db.add(
                    MartAspectWindow(
                        **keys,
                        **common,
                        aspect_id=aspect_id,
                        text_review_count=text_n,
                        mention_count=mention,
                        negative_count=negative,
                        negative_rate=_rate(negative, mention),
                        complaint_prevalence=_rate(negative, text_n),
                    )
                )
                rows_written += 1
                if window_type == "week" and scope == "category":
                    weekly[(category_id, aspect_id)][window_start] = (mention, negative)

    alerts = _build_alerts(db, weekly, weeks[-1] if weeks else None, common)
    db.flush()
    return {"rows": rows_written, "alerts": alerts, "data_as_of": data_as_of}


def _build_alerts(db: Session, weekly: dict, latest_week: date | None, common: dict) -> int:
    """Complaint monitor đơn giản cho tuần mới nhất, theo category × aspect."""
    if latest_week is None:
        return 0
    count = 0
    for (category_id, aspect_id), by_week in sorted(weekly.items()):
        mention, negative = by_week.get(latest_week, (0, 0))
        if negative == 0:
            continue
        hist_mention = sum(m for week, (m, _) in by_week.items() if week < latest_week)
        hist_negative = sum(n for week, (_, n) in by_week.items() if week < latest_week)
        rate, baseline = _rate(negative, mention), _rate(hist_negative, hist_mention)

        if mention < MIN_SUPPORT:
            status = "insufficient_sample"
            reason = (
                f"Chỉ {mention} review nhắc aspect trong tuần (cần ít nhất {MIN_SUPPORT}); chưa đủ mẫu để kết luận."
            )
        elif baseline is None:
            status, reason = "watch", "Chưa có dữ liệu các tuần trước để so sánh."
        elif rate - baseline >= EMERGING_DELTA:
            status = "emerging"
            reason = f"Tỷ lệ chê {rate:.0%} cao hơn baseline {baseline:.0%} của các tuần trước."
        else:
            status = "watch"
            reason = f"Tỷ lệ chê {rate:.0%}, chưa tăng đáng kể so với baseline {baseline:.0%}."

        db.add(
            Alert(
                **common,
                window_type="week",
                window_start=latest_week,
                scope="category",
                category_id=category_id,
                product_id=None,
                aspect_id=aspect_id,
                support_n=mention,
                negative_count=negative,
                negative_rate=rate,
                baseline_rate=baseline,
                status=status,
                reason=reason,
            )
        )
        count += 1
    return count
