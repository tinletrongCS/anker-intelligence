"""Dữ liệu MINH HỌA cho dev/test. Tên sản phẩm, review và nhãn AI đều là dữ liệu giả lập.

- Taxonomy ở đây chỉ là bản nháp để giao diện có nhãn; taxonomy chính thức do R3 làm (M02).
- Nhãn AI được viết tay, không phải output của model.
- review_key đều có tiền tố "seed:" để scripts.seed không xóa nhầm dữ liệu thật.
"""

from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import NamedTuple

from sqlalchemy import delete, func, or_, select, text, update
from sqlalchemy.orm import Session

from core.timeutils import ICT, utc_now
from models import (
    AbsaAspect,
    AbsaPrediction,
    Alert,
    Aspect,
    AspectApplicability,
    Category,
    MartAspectWindow,
    MartReviewWindow,
    PipelineRun,
    PredictionSet,
    Product,
    Review,
    ReviewRevision,
)
from scripts.fixtures.fake_gold import build_fake_gold

SEED_KEY_PREFIX = "seed:"
PREDICTION_SET_ID = "ps_seed_v1"
TAXONOMY_VERSION = "taxonomy_seed_v1"
SEED_JOB_NAME = "seed_fixture"

CATEGORIES = [
    ("charger", "Củ sạc"),
    ("cable", "Cáp sạc"),
    ("power_bank", "Pin dự phòng"),
    ("earphones", "Tai nghe"),
]

ASPECTS = [
    ("charging_speed", "Tốc độ sạc", "Nhận xét về sạc nhanh/chậm"),
    ("thermal_behavior", "Nhiệt độ khi dùng", "Nóng, ấm khi sạc hoặc sử dụng"),
    ("build_quality", "Chất lượng hoàn thiện", "Vỏ, chất liệu, kích thước, trọng lượng"),
    ("durability", "Độ bền", "Hỏng, gãy, chai pin sau thời gian dùng"),
    ("compatibility", "Tương thích thiết bị", "Dùng được với điện thoại/laptop nào"),
    ("battery_capacity", "Dung lượng pin", "Pin trâu, sạc được bao nhiêu lần"),
    ("sound_quality", "Chất lượng âm thanh", "Âm bass/treble, chống ồn"),
    ("connectivity", "Kết nối Bluetooth", "Kết nối nhanh, chập chờn, mất kết nối"),
    ("comfort", "Độ thoải mái khi đeo", "Đau tai, êm tai"),
    ("price_value", "Giá trị so với giá tiền", "Đắt, rẻ, đáng tiền"),
]

APPLICABLE = {
    "charger": {"charging_speed", "thermal_behavior", "build_quality", "durability", "compatibility", "price_value"},
    "cable": {"charging_speed", "build_quality", "durability", "compatibility", "price_value"},
    "power_bank": {
        "charging_speed",
        "thermal_behavior",
        "build_quality",
        "durability",
        "compatibility",
        "battery_capacity",
        "price_value",
    },
    "earphones": {
        "build_quality",
        "durability",
        "battery_capacity",
        "sound_quality",
        "connectivity",
        "comfort",
        "price_value",
    },
}

PRODUCTS = [
    ("charger", "Củ sạc nhanh 20W (mẫu)"),
    ("charger", "Củ sạc GaN 65W (mẫu)"),
    ("cable", "Cáp USB-C 1m (mẫu)"),
    ("cable", "Cáp USB-C bọc dù 2m (mẫu)"),
    ("power_bank", "Pin dự phòng 10.000mAh (mẫu)"),
    ("power_bank", "Pin dự phòng 20.000mAh (mẫu)"),
    ("earphones", "Tai nghe true wireless (mẫu)"),
    ("earphones", "Tai nghe chống ồn (mẫu)"),
]


class R(NamedTuple):
    product: int  # số thứ tự trong PRODUCTS, bắt đầu từ 1
    created: str  # giờ Việt Nam "YYYY-MM-DD HH:MM"
    rating: int | None
    text: str
    status: str  # ok | pending | invalid_output | model_error; "-" khi text rỗng
    aspects: tuple = ()  # (aspect_id, sentiment, evidence_text)


P, N, U = "positive", "negative", "neutral"

REVIEWS = [
    R(
        1,
        "2026-10-27 08:30",
        5,
        "Sạc nhanh, cắm iPhone 30 phút được hơn 50%.",
        "ok",
        (("charging_speed", P, "Sạc nhanh"),),
    ),
    R(
        1,
        "2026-11-03 20:10",
        4,
        "Sạc ổn, hơi ấm khi sạc lâu nhưng chấp nhận được.",
        "ok",
        (("thermal_behavior", U, "hơi ấm khi sạc lâu"),),
    ),
    R(1, "2026-11-10 12:00", 5, "Nhỏ gọn, giá hợp lý.", "ok", (("price_value", P, "giá hợp lý"),)),
    R(
        1,
        "2026-11-17 09:15",
        3,
        "Sạc nhanh nhưng nóng.",
        "ok",
        (("charging_speed", P, "Sạc nhanh"), ("thermal_behavior", N, "nóng")),
    ),
    R(1, "2026-11-18 21:40", 5, "", "-"),
    R(1, "2026-11-19 07:05", 4, "Dùng được, chưa thấy gì bất thường.", "pending"),
    R(
        2,
        "2026-10-28 10:20",
        5,
        "Sạc laptop và điện thoại cùng lúc rất tiện, tương thích tốt với MacBook.",
        "ok",
        (("compatibility", P, "tương thích tốt với MacBook"),),
    ),
    R(
        2,
        "2026-11-04 15:45",
        4,
        "Sạc nhanh, có điều cục sạc hơi nóng.",
        "ok",
        (("charging_speed", P, "Sạc nhanh"), ("thermal_behavior", N, "cục sạc hơi nóng")),
    ),
    R(
        2,
        "2026-11-11 09:00",
        4,
        "Hoàn thiện chắc chắn, chân cắm không lỏng.",
        "ok",
        (("build_quality", P, "Hoàn thiện chắc chắn"),),
    ),
    R(
        2,
        "2026-11-16 22:30",
        2,
        "Sạc laptop được 20 phút là nóng ran, phải rút ra.",
        "ok",
        (("thermal_behavior", N, "nóng ran"),),
    ),
    R(2, "2026-11-17 13:10", 2, "Nóng quá, sợ cháy nổ.", "ok", (("thermal_behavior", N, "Nóng quá"),)),
    R(
        2,
        "2026-11-18 18:25",
        3,
        "Tốc độ sạc ổn nhưng nóng kinh khủng.",
        "ok",
        (("charging_speed", P, "Tốc độ sạc ổn"), ("thermal_behavior", N, "nóng kinh khủng")),
    ),
    R(2, "2026-11-20 11:50", 1, "Sạc một lúc thì tự ngắt, cục sạc rất nóng.", "invalid_output"),
    R(2, "2026-11-21 16:00", 4, "Giá hơi cao so với mặt bằng chung nhưng đáng tiền.", "model_error"),
    R(
        3,
        "2026-10-29 19:00",
        5,
        "Dây chắc, sạc nhanh ổn định.",
        "ok",
        (("build_quality", P, "Dây chắc"), ("charging_speed", P, "sạc nhanh ổn định")),
    ),
    R(3, "2026-11-05 08:45", 2, "Dùng 2 tuần đã gãy đầu cáp.", "ok", (("durability", N, "gãy đầu cáp"),)),
    R(
        3,
        "2026-11-12 14:30",
        4,
        "Cắm vào Samsung nhận sạc nhanh, giá rẻ.",
        "ok",
        (("compatibility", P, "Cắm vào Samsung nhận sạc nhanh"), ("price_value", P, "giá rẻ")),
    ),
    R(3, "2026-11-19 10:15", 3, "Dây hơi ngắn so với mong đợi.", "ok", (("build_quality", N, "Dây hơi ngắn"),)),
    R(
        4,
        "2026-10-30 21:00",
        5,
        "Bọc dù rất bền, dùng 3 tháng vẫn như mới.",
        "ok",
        (("durability", P, "Bọc dù rất bền"),),
    ),
    R(4, "2026-11-06 09:30", 4, "", "-"),
    R(
        4,
        "2026-11-13 23:10",
        5,
        "Dài, tiện nằm dùng điện thoại, sạc nhanh.",
        "ok",
        (("charging_speed", P, "sạc nhanh"),),
    ),
    R(4, "2026-11-20 17:40", 2, "Không tương thích với iPad đời cũ, sạc chập chờn.", "pending"),
    R(5, "2026-10-27 12:20", 5, "Pin trâu, sạc đầy điện thoại 2 lần.", "ok", (("battery_capacity", P, "Pin trâu"),)),
    R(
        5,
        "2026-11-03 09:10",
        3,
        "Dung lượng không như quảng cáo, chỉ sạc được hơn 1 lần.",
        "ok",
        (("battery_capacity", N, "Dung lượng không như quảng cáo"),),
    ),
    R(
        5,
        "2026-11-10 19:35",
        4,
        "Nhỏ gọn bỏ túi, hơi ấm khi sạc nhanh.",
        "ok",
        (("thermal_behavior", U, "hơi ấm khi sạc nhanh"),),
    ),
    R(
        5,
        "2026-11-17 08:00",
        5,
        "Sạc nhanh cho cả máy và pin, giá tốt.",
        "ok",
        (("charging_speed", P, "Sạc nhanh"), ("price_value", P, "giá tốt")),
    ),
    R(5, "2026-11-21 20:20", 4, "Ổn trong tầm giá.", "pending"),
    R(
        6,
        "2026-10-31 10:00",
        4,
        "Pin to nhưng nặng.",
        "ok",
        (("battery_capacity", P, "Pin to"), ("build_quality", N, "nặng")),
    ),
    R(
        6,
        "2026-11-07 16:30",
        5,
        "Sạc laptop được, rất tiện khi đi công tác.",
        "ok",
        (("compatibility", P, "Sạc laptop được"),),
    ),
    R(
        6,
        "2026-11-14 13:45",
        2,
        "Sau 1 tháng pin chai nhanh, sạc vào không giữ được lâu.",
        "ok",
        (("durability", N, "pin chai nhanh"), ("battery_capacity", N, "không giữ được lâu")),
    ),
    R(6, "2026-11-18 11:05", 3, "Vỏ nhựa dễ trầy.", "ok", (("build_quality", N, "Vỏ nhựa dễ trầy"),)),
    R(7, "2026-10-28 21:15", 5, "Âm thanh hay, bass chắc.", "ok", (("sound_quality", P, "Âm thanh hay"),)),
    R(
        7,
        "2026-11-04 07:50",
        4,
        "Kết nối nhanh, đeo lâu hơi đau tai.",
        "ok",
        (("connectivity", P, "Kết nối nhanh"), ("comfort", N, "đeo lâu hơi đau tai")),
    ),
    R(7, "2026-11-11 18:00", 3, "Hay bị mất kết nối một bên.", "ok", (("connectivity", N, "mất kết nối một bên"),)),
    R(
        7,
        "2026-11-16 12:40",
        4,
        "Pin dùng được cả ngày, âm thanh ổn so với giá.",
        "ok",
        (("battery_capacity", P, "Pin dùng được cả ngày"), ("sound_quality", P, "âm thanh ổn")),
    ),
    R(7, "2026-11-20 22:00", 5, "", "-"),
    R(8, "2026-10-29 09:25", 5, "Chống ồn tốt, đi máy bay rất êm.", "ok", (("sound_quality", P, "Chống ồn tốt"),)),
    R(
        8,
        "2026-11-08 15:00",
        4,
        "Đeo êm tai, âm hơi thiếu treble.",
        "ok",
        (("comfort", P, "Đeo êm tai"), ("sound_quality", N, "âm hơi thiếu treble")),
    ),
    R(
        8,
        "2026-11-15 20:30",
        2,
        "Bluetooth chập chờn khi kết nối laptop.",
        "ok",
        (("connectivity", N, "Bluetooth chập chờn"),),
    ),
    R(
        8,
        "2026-11-19 14:10",
        4,
        "Âm thanh tốt nhưng giá cao.",
        "ok",
        (("sound_quality", P, "Âm thanh tốt"), ("price_value", N, "giá cao")),
    ),
]

# Review bị sửa nội dung: kết quả AI của revision cũ KHÔNG áp dụng cho revision mới -> pending
EDITED_REVIEW = {
    "product": 1,
    "created": "2026-11-12 10:00",
    "first": (4, "Sạc ổn.", (("charging_speed", P, "Sạc ổn"),)),
    "edited_at": "2026-11-20 09:00",
    "second": (2, "Sạc ổn nhưng sau 1 tuần thì cục sạc nóng lên rất nhanh."),
}

ERROR_MESSAGES = {
    "invalid_output": "Model trả JSON sai schema sau 2 lần thử (dữ liệu minh họa)",
    "model_error": "Timeout khi gọi llama-server (dữ liệu minh họa)",
}

BUSINESS_TABLES = [
    "alert",
    "mart_aspect_window",
    "mart_review_window",
    "pipeline_run",
    "absa_aspect",
    "absa_prediction",
    "review_revision",
    "review",
    "prediction_set",
    "aspect_applicability",
    "dim_aspect",
    "dim_product",
]


def _local(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%d %H:%M").replace(tzinfo=ICT)


def _utc(dt: datetime) -> datetime:
    # Lưu UTC để SQLite (không giữ múi giờ) và PostgreSQL cho cùng kết quả
    return dt.astimezone(UTC)


def clear_business_data(db: Session) -> None:
    """Xóa dữ liệu nghiệp vụ, giữ schema_migrations và dim_category."""
    if db.get_bind().dialect.name == "postgresql":
        db.execute(text(f"TRUNCATE {', '.join(BUSINESS_TABLES)} RESTART IDENTITY CASCADE"))
        return
    db.execute(update(Review).values(current_revision_id=None))
    for table in BUSINESS_TABLES:
        db.execute(text(f"DELETE FROM {table}"))


def count_non_seed_rows(db: Session) -> dict[str, int]:
    """Đếm dữ liệu KHÔNG do seed tạo (của R1–R3). Khác 0 ở mục nào thì không được xóa toàn bộ DB."""
    seed_like = f"{SEED_KEY_PREFIX}%"
    counts = {
        "review": db.scalar(select(func.count()).select_from(Review).where(Review.review_key.not_like(seed_like))),
        "dim_product": db.scalar(
            select(func.count()).select_from(Product).where(Product.product_key.not_like(seed_like))
        ),
        "prediction_set": db.scalar(
            select(func.count()).select_from(PredictionSet).where(PredictionSet.prediction_set_id != PREDICTION_SET_ID)
        ),
        "dim_aspect": db.scalar(
            select(func.count()).select_from(Aspect).where(Aspect.taxonomy_version != TAXONOMY_VERSION)
        ),
        "pipeline_run": db.scalar(
            select(func.count()).select_from(PipelineRun).where(PipelineRun.job_name != SEED_JOB_NAME)
        ),
    }
    return {table: n for table, n in counts.items() if n}


def clear_seed_data(db: Session) -> dict[str, int]:
    """Chỉ xóa những dòng do seed tạo; dữ liệu thật của R1–R3 được giữ nguyên.

    Dùng khi DB dùng chung (Supabase) chuyển từ dữ liệu minh họa sang dữ liệu thật.
    """
    seed_like = f"{SEED_KEY_PREFIX}%"
    products = list(db.scalars(select(Product.product_id).where(Product.product_key.like(seed_like))))
    reviews = list(db.scalars(select(Review.review_id).where(Review.review_key.like(seed_like))))
    revisions = list(db.scalars(select(ReviewRevision.revision_id).where(ReviewRevision.review_id.in_(reviews))))
    predictions = list(
        db.scalars(
            select(AbsaPrediction.prediction_id).where(
                or_(AbsaPrediction.revision_id.in_(revisions), AbsaPrediction.prediction_set_id == PREDICTION_SET_ID)
            )
        )
    )

    for model in (Alert, MartAspectWindow, MartReviewWindow):
        db.execute(
            delete(model).where(or_(model.prediction_set_id == PREDICTION_SET_ID, model.product_id.in_(products)))
        )
    db.execute(delete(PipelineRun).where(PipelineRun.job_name == SEED_JOB_NAME))
    db.execute(delete(AbsaAspect).where(AbsaAspect.prediction_id.in_(predictions)))
    db.execute(delete(AbsaPrediction).where(AbsaPrediction.prediction_id.in_(predictions)))
    db.execute(update(Review).where(Review.review_id.in_(reviews)).values(current_revision_id=None))
    db.execute(delete(ReviewRevision).where(ReviewRevision.review_id.in_(reviews)))
    db.execute(delete(Review).where(Review.review_id.in_(reviews)))
    db.execute(delete(Product).where(Product.product_id.in_(products)))
    db.execute(delete(PredictionSet).where(PredictionSet.prediction_set_id == PREDICTION_SET_ID))

    # Aspect của taxonomy seed chỉ xóa khi dữ liệu thật không còn dùng tới
    in_use = (
        set(db.scalars(select(AbsaAspect.aspect_id).distinct()))
        | set(db.scalars(select(MartAspectWindow.aspect_id).distinct()))
        | set(db.scalars(select(Alert.aspect_id).distinct()))
    )
    seed_aspects = [
        aspect_id
        for aspect_id in db.scalars(select(Aspect.aspect_id).where(Aspect.taxonomy_version == TAXONOMY_VERSION))
        if aspect_id not in in_use
    ]
    db.execute(delete(AspectApplicability).where(AspectApplicability.aspect_id.in_(seed_aspects)))
    db.execute(delete(Aspect).where(Aspect.aspect_id.in_(seed_aspects)))
    db.flush()
    return {"reviews": len(reviews), "products": len(products), "aspects": len(seed_aspects)}


def _add_revision(db: Session, review: Review, n: int, body: str, rating: int | None, fetched: datetime, idx: int):
    revision = ReviewRevision(
        review_id=review.review_id,
        content_hash="sha256:" + sha256(body.encode()).hexdigest(),
        text=body,
        rating=rating,
        fetched_at=_utc(fetched),
        ingested_at=_utc(fetched + timedelta(seconds=2)),
        ingest_mode="backfill",
        first_event_id=f"seed-evt-{n:03d}-{idx}",
    )
    db.add(revision)
    db.flush()
    review.current_revision_id = revision.revision_id
    return revision


def _add_prediction(db: Session, revision: ReviewRevision, category_id: str, status: str, aspects, predicted_at):
    prediction = AbsaPrediction(
        revision_id=revision.revision_id,
        prediction_set_id=PREDICTION_SET_ID,
        status=status,
        error_message=ERROR_MESSAGES.get(status),
        predicted_at=_utc(predicted_at),
    )
    db.add(prediction)
    db.flush()
    for aspect_id, sentiment, evidence in aspects if status == "ok" else ():
        # Kiểm tra fixture để không seed nhãn sai
        assert aspect_id in APPLICABLE[category_id], f"{aspect_id} không áp dụng cho {category_id}"
        assert evidence in revision.text, f"evidence '{evidence}' không có trong review"
        db.add(
            AbsaAspect(
                prediction_id=prediction.prediction_id,
                aspect_id=aspect_id,
                sentiment=sentiment,
                evidence_text=evidence,
                evidence_grounded=True,
            )
        )


def _add_review(db: Session, n: int, product: Product, created: datetime) -> Review:
    review = Review(
        review_key=f"{SEED_KEY_PREFIX}shop:rv_{n:03d}",
        product_id=product.product_id,
        category_id=product.category_id,
        review_created_at=_utc(created),
    )
    db.add(review)
    db.flush()
    return review


def seed_database(db: Session) -> dict:
    for category_id, name in CATEGORIES:
        db.merge(Category(category_id=category_id, display_name=name))
    for aspect_id, name, description in ASPECTS:
        db.add(
            Aspect(aspect_id=aspect_id, display_name=name, description=description, taxonomy_version=TAXONOMY_VERSION)
        )
    db.flush()
    for category_id, applicable in APPLICABLE.items():
        for aspect_id, _, _ in ASPECTS:
            db.add(
                AspectApplicability(category_id=category_id, aspect_id=aspect_id, applicable=aspect_id in applicable)
            )
    db.add(
        PredictionSet(
            prediction_set_id=PREDICTION_SET_ID,
            model_name="fixture (nhãn viết tay, không phải model)",
            prompt_version="n/a",
            taxonomy_version=TAXONOMY_VERSION,
            is_active=True,
        )
    )

    products = [
        Product(product_key=f"{SEED_KEY_PREFIX}shop:item_{i:02d}", category_id=category_id, product_name=name)
        for i, (category_id, name) in enumerate(PRODUCTS, start=1)
    ]
    db.add_all(products)
    db.flush()

    for n, spec in enumerate(REVIEWS, start=1):
        product = products[spec.product - 1]
        created = _local(spec.created)
        fetched = created + timedelta(minutes=10)
        review = _add_review(db, n, product, created)
        revision = _add_revision(db, review, n, spec.text, spec.rating, fetched, 1)
        if spec.text.strip() and spec.status != "pending":
            _add_prediction(
                db, revision, product.category_id, spec.status, spec.aspects, fetched + timedelta(seconds=3)
            )

    n = len(REVIEWS) + 1
    product = products[EDITED_REVIEW["product"] - 1]
    created = _local(EDITED_REVIEW["created"])
    review = _add_review(db, n, product, created)
    rating, body, aspects = EDITED_REVIEW["first"]
    first = _add_revision(db, review, n, body, rating, created + timedelta(minutes=10), 1)
    _add_prediction(db, first, product.category_id, "ok", aspects, created + timedelta(minutes=10, seconds=3))
    rating, body = EDITED_REVIEW["second"]
    _add_revision(db, review, n, body, rating, _local(EDITED_REVIEW["edited_at"]), 2)

    run = PipelineRun(
        job_name=SEED_JOB_NAME,
        status="running",
        started_at=utc_now(),
        note="Gold GIẢ LẬP từ dữ liệu seed; số chính thức do Spark job của R2 ghi",
    )
    db.add(run)
    db.flush()
    gold = build_fake_gold(db, PREDICTION_SET_ID, run.run_id)
    run.status = "success"
    run.finished_at = utc_now()
    run.data_as_of = gold["data_as_of"]
    run.rows_out = gold["rows"]
    db.flush()

    return {
        "products": len(products),
        "reviews": n,
        "prediction_set_id": PREDICTION_SET_ID,
        "gold_rows": gold["rows"],
        "alerts": gold["alerts"],
    }
