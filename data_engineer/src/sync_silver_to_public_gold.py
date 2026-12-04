from __future__ import annotations

import argparse
import os
import sys
from datetime import timedelta
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config


def get_active_prediction_set(conn: psycopg.Connection, explicit_id: str | None) -> str:
    with conn.cursor() as cur:
        if explicit_id:
            cur.execute(
                "SELECT prediction_set_id FROM public.prediction_set WHERE prediction_set_id = %s",
                (explicit_id,),
            )
            row = cur.fetchone()
            if not row:
                raise RuntimeError(f"prediction_set_id '{explicit_id}' not found in public.prediction_set")
            return row[0]

        cur.execute(
            "SELECT prediction_set_id FROM public.prediction_set WHERE is_active = true ORDER BY 1 LIMIT 1"
        )
        row = cur.fetchone()
        if row:
            return row[0]

        cur.execute("SELECT prediction_set_id FROM public.prediction_set ORDER BY 1 LIMIT 1")
        row = cur.fetchone()
        if row:
            return row[0]

    raise RuntimeError(
        "Table public.prediction_set is empty. Run migration 002_reference_data.sql or seed first."
    )


SILVER_TABLE = "public.silver_reviews_clean"
STAGE_TABLE = "pg_temp.silver_reviews_stage"
DELTA_TABLE = "pg_temp.silver_live_delta"
SYNC_MODES = ("backfill", "replay")
# Silver columns the sync below reads; only these are copied when Silver lives in another database.
STAGE_COLUMNS = (
    "review_key", "event_id", "product_key", "parent_asin", "category_id", "product_title",
    "rating", "review_text_clean", "full_text_for_nlp", "review_created_at", "fetched_at", "ingest_mode",
)

# Alert = việc cần làm cho người bán. Ngưỡng đếm theo LƯỢT NHẮC aspect trong kỳ (alert.support_n).
ALERT_RECENT_WEEKS = 8      # chỉ sinh alert cho 8 tuần gần nhất đã đủ ngày (+ kỳ 28 ngày hiện tại)
# Ngưỡng theo phạm vi: một sản phẩm ít review hơn cả nhóm hàng (kỳ 28 ngày gần nhất chỉ 13/550 cặp sản phẩm x aspect
# có >= 20 lượt nhắc), nên cấp sản phẩm dùng ngưỡng thấp hơn. Dưới ngưỡng -> insufficient_sample (trừ safety_hazard).
ALERT_MIN_MENTIONS = {"category": 20, "product": 10}
ALERT_MIN_NEGATIVES = {"category": 5, "product": 3}
ALERT_MIN_EXCESS = 3        # emerging cần vượt baseline ít nhất 3 lời chê, không chỉ tăng tỷ lệ

_QA = "Gửi QA kiểm tra lô hàng gần đây; so sánh với sản phẩm cùng dòng."
_COMPAT = "Ghi rõ thiết bị/dòng máy tương thích trên listing, thêm hướng dẫn sử dụng."
_LISTING = "Sửa mô tả, ảnh và thông số trên listing cho đúng thực tế."
ACTION_BY_ASPECT = {  # đủ 22 aspect của taxonomy_v2
    "safety_hazard": "Đọc ngay các review chê, báo QA; nếu xác nhận cháy/nổ/hỏng thiết bị thì tạm ngưng bán và kiểm tra lô hàng.",
    **dict.fromkeys(
        ["durability", "build_quality", "connector_fit", "thermal_behavior", "battery_capacity", "recharge_time",
         "charging_speed", "indicator_light", "noise", "data_transfer", "protection"],
        _QA,
    ),
    **dict.fromkeys(["compatibility", "fit_cutouts", "placement_alignment"], _COMPAT),
    **dict.fromkeys(["size_portability", "cable_length", "appearance", "slimness", "grip_feel"], _LISTING),
    "customer_support": "Rà soát quy trình bảo hành và phản hồi khách hàng.",
    "price_value": "Xem lại giá và khuyến mãi so với đối thủ.",
}


def stage_silver_from(silver_dsn: str, conn: psycopg.Connection, only_live: bool = False) -> int:
    """Stream Silver from the DE database (local Docker) into a temp table on the target (Supabase).

    Bronze/Silver (~300 MB for the full dataset) stay out of the serving database, whose free plan caps at 500 MB.
    The temp table lives only for this connection and is dropped after the sync commits.
    """
    cols = ", ".join(STAGE_COLUMNS)
    where = " WHERE ingest_mode = 'live'" if only_live else ""  # replay: chỉ chép dòng live
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {STAGE_TABLE}")
        cur.execute(
            """
            CREATE TEMP TABLE silver_reviews_stage (
                review_key TEXT NOT NULL, event_id TEXT, product_key TEXT NOT NULL, parent_asin TEXT NOT NULL,
                category_id TEXT NOT NULL, product_title TEXT, rating INTEGER, review_text_clean TEXT,
                full_text_for_nlp TEXT, review_created_at TIMESTAMPTZ, fetched_at TIMESTAMPTZ, ingest_mode TEXT
            )
            """
        )
        with (
            psycopg.connect(silver_dsn) as src,
            src.cursor() as src_cur,
            src_cur.copy(f"COPY (SELECT {cols} FROM {SILVER_TABLE}{where}) TO STDOUT") as out,
            cur.copy(f"COPY {STAGE_TABLE} ({cols}) FROM STDIN") as inp,
        ):
            for chunk in out:
                inp.write(chunk)
        cur.execute(f"ANALYZE {STAGE_TABLE}")
        cur.execute(f"SELECT COUNT(*) FROM {STAGE_TABLE}")
        return cur.fetchone()[0]


def sync_silver_to_public_operational(
    conn: psycopg.Connection, replace_business_tables: bool, silver_table: str = SILVER_TABLE, mode: str = "backfill"
) -> tuple[int, int]:
    """Upsert Silver (silver_table) into public.dim_product, public.review, public.review_revision.

    Rows whose values did not change are left untouched, so re-running does not rewrite (and bloat) the tables.

    mode="backfill": đọc toàn bộ Silver (~156k dòng, ~3 phút trên Neon), cập nhật cả sản phẩm cũ.
    mode="replay": chỉ các dòng Silver ingest_mode='live' (batch replay/live) chưa có revision hiện hành khớp text,
    thường vài dòng -> vài giây. Sản phẩm đã có giữ nguyên (chỉ thêm sản phẩm mới), revision ghi ingest_mode='live'.
    """
    if mode not in SYNC_MODES:
        raise ValueError(f"mode phải là một trong {SYNC_MODES}")
    replay = mode == "replay"
    if replay and replace_business_tables:
        raise ValueError("--replace-seed chỉ dùng với mode backfill")
    with conn.cursor() as cur:
        if replay:
            cur.execute(f"DROP TABLE IF EXISTS {DELTA_TABLE}")
            cur.execute(
                f"""
                CREATE TEMP TABLE silver_live_delta ON COMMIT DROP AS
                SELECT s.*
                FROM {silver_table} s
                WHERE s.ingest_mode = 'live'
                  AND NOT EXISTS (
                      SELECT 1
                      FROM public.review r
                      JOIN public.review_revision rr ON rr.revision_id = r.current_revision_id
                      WHERE r.review_key = s.review_key
                        AND rr.content_hash = md5(COALESCE(NULLIF(TRIM(s.full_text_for_nlp), ''),
                                                           NULLIF(TRIM(s.review_text_clean), ''), ''))
                  )
                """
            )
            print(f"[SYNC replay] {cur.rowcount:,} dòng Silver live mới/đổi text")
            silver_table = DELTA_TABLE
        if replace_business_tables:
            cur.execute(
                """
                TRUNCATE TABLE
                    public.alert,
                    public.mart_aspect_window,
                    public.mart_review_window,
                    public.absa_aspect,
                    public.absa_prediction,
                    public.review_revision,
                    public.review,
                    public.dim_product
                RESTART IDENTITY CASCADE;
                """
            )

        # 1. Upsert dim_product (choose dominant category_id per parent_asin to keep product-category 1:1).
        #    Replay chỉ thấy vài review nên không được đếm lại category chiếm đa số: chỉ thêm sản phẩm mới.
        product_conflict = "DO NOTHING" if replay else """DO UPDATE SET
                category_id = EXCLUDED.category_id,
                product_name = EXCLUDED.product_name,
                sku = EXCLUDED.sku
            WHERE (public.dim_product.category_id, public.dim_product.product_name, public.dim_product.sku)
                IS DISTINCT FROM (EXCLUDED.category_id, EXCLUDED.product_name, EXCLUDED.sku)"""
        cur.execute(
            f"""
            WITH prod_ranked AS (
                SELECT
                    parent_asin,
                    product_key,
                    category_id,
                    COALESCE(NULLIF(TRIM(MAX(product_title)), ''), 'Anker Product ' || parent_asin) AS product_name,
                    COUNT(*) AS cnt,
                    ROW_NUMBER() OVER (PARTITION BY parent_asin ORDER BY COUNT(*) DESC, category_id ASC) AS rn
                FROM {silver_table}
                GROUP BY parent_asin, product_key, category_id
            )
            INSERT INTO public.dim_product (product_key, category_id, product_name, sku)
            SELECT product_key, category_id, product_name, parent_asin
            FROM prod_ranked
            WHERE rn = 1
            ON CONFLICT (product_key) {product_conflict};
            """
        )

        # 2. Upsert review (join dim_product to resolve internal product_id & keep category_id aligned)
        cur.execute(
            f"""
            INSERT INTO public.review (review_key, product_id, category_id, review_created_at)
            SELECT
                s.review_key,
                dp.product_id,
                dp.category_id,
                s.review_created_at
            FROM {silver_table} s
            JOIN public.dim_product dp ON dp.product_key = s.product_key
            ON CONFLICT (review_key) DO UPDATE SET
                product_id = EXCLUDED.product_id,
                category_id = EXCLUDED.category_id,
                review_created_at = COALESCE(EXCLUDED.review_created_at, public.review.review_created_at),
                updated_at = now()
            WHERE (public.review.product_id, public.review.category_id, public.review.review_created_at)
                IS DISTINCT FROM (
                    EXCLUDED.product_id,
                    EXCLUDED.category_id,
                    COALESCE(EXCLUDED.review_created_at, public.review.review_created_at)
                );
            """
        )

        # 3. Upsert review_revision (has_text is GENERATED ALWAYS - never insert it)
        mode_label = "live" if replay else "backfill"
        cur.execute(
            f"""
            INSERT INTO public.review_revision (
                review_id, content_hash, "text", rating, fetched_at, ingest_mode, first_event_id
            )
            SELECT
                r.review_id,
                md5(COALESCE(NULLIF(TRIM(s.full_text_for_nlp), ''), NULLIF(TRIM(s.review_text_clean), ''), '')),
                COALESCE(NULLIF(TRIM(s.full_text_for_nlp), ''), NULLIF(TRIM(s.review_text_clean), '')),
                CASE WHEN s.rating BETWEEN 1 AND 5 THEN s.rating::smallint ELSE NULL END,
                COALESCE(s.fetched_at, s.review_created_at, now()),
                '{mode_label}',
                s.event_id
            FROM {silver_table} s
            JOIN public.review r ON r.review_key = s.review_key
            ON CONFLICT (review_id, content_hash) DO NOTHING;
            """
        )

        # 4. Point review.current_revision_id to the revision matching current Silver text
        cur.execute(
            f"""
            UPDATE public.review r
            SET current_revision_id = rr.revision_id,
                updated_at = now()
            FROM {silver_table} s
            JOIN public.review_revision rr
              ON rr.content_hash = md5(COALESCE(NULLIF(TRIM(s.full_text_for_nlp), ''), NULLIF(TRIM(s.review_text_clean), ''), ''))
            WHERE r.review_key = s.review_key
              AND rr.review_id = r.review_id
              AND r.current_revision_id IS DISTINCT FROM rr.revision_id;
            """
        )

        cur.execute("SELECT COUNT(*) FROM public.dim_product;")
        n_prod = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM public.review;")
        n_rev = cur.fetchone()[0]

    conn.commit()
    return n_prod, n_rev


def gold_is_stale(conn: psycopg.Connection, prediction_set_id: str) -> bool:
    """True nếu có review/revision/kết quả AI mới hơn lần build Gold thành công gần nhất (replay: bỏ qua lượt rảnh).

    Không thấy được việc xoá dữ liệu: demo_revert tự build lại Gold sau khi xoá.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                (SELECT MAX(started_at) FROM public.pipeline_run
                  WHERE job_name = 'de_gold_publish_pg' AND status = 'success' AND note LIKE %s) AS last_gold,
                GREATEST(
                    (SELECT MAX(updated_at) FROM public.review),
                    (SELECT MAX(ingested_at) FROM public.review_revision),
                    (SELECT MAX(stored_at) FROM public.absa_prediction WHERE prediction_set_id = %s)
                ) AS last_change
            """,
            (f"ps={prediction_set_id};%", prediction_set_id),
        )
        last_gold, last_change = cur.fetchone()
    conn.commit()
    return last_gold is None or (last_change is not None and last_change >= last_gold)


def build_and_publish_gold(conn: psycopg.Connection, prediction_set_id: str) -> dict[str, int]:
    """Compute Gold marts (mart_review_window, mart_aspect_window, alert) atomically in one transaction."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO public.pipeline_run (job_name, status, started_at, note)
            VALUES ('de_gold_publish_pg', 'running', now(), %s)
            RETURNING run_id;
            """,
            (f"prediction_set_id={prediction_set_id}",),
        )
        run_id = cur.fetchone()[0]
    conn.commit()

    try:
        with conn.cursor() as cur:
            # Determine deterministic data_as_of and max anchor date in +07:00
            cur.execute(
                """
                WITH bounds AS (
                    SELECT
                        GREATEST(
                            COALESCE((SELECT MAX(fetched_at) FROM public.review_revision), now()),
                            COALESCE(
                                (SELECT MAX(predicted_at) FROM public.absa_prediction WHERE prediction_set_id = %s),
                                '1970-01-01T00:00:00Z'::timestamptz
                            )
                        ) AS data_as_of,
                        COALESCE(
                            (
                                SELECT MAX((COALESCE(r.review_created_at, rr.fetched_at) AT TIME ZONE 'Asia/Ho_Chi_Minh')::date)
                                FROM public.review r
                                JOIN public.review_revision rr ON rr.revision_id = r.current_revision_id
                            ),
                            (now() AT TIME ZONE 'Asia/Ho_Chi_Minh')::date
                        ) AS anchor_date,
                        (SELECT COUNT(*) FROM public.review WHERE current_revision_id IS NOT NULL) AS rows_in
                )
                SELECT data_as_of, anchor_date, rows_in FROM bounds;
                """,
                (prediction_set_id,),
            )
            data_as_of, anchor_date, rows_in = cur.fetchone()

            # Replace all Gold rows for this prediction_set_id atomically (idempotent)
            cur.execute("DELETE FROM public.alert WHERE prediction_set_id = %s;", (prediction_set_id,))
            cur.execute("DELETE FROM public.mart_aspect_window WHERE prediction_set_id = %s;", (prediction_set_id,))
            cur.execute("DELETE FROM public.mart_review_window WHERE prediction_set_id = %s;", (prediction_set_id,))

            # 1. mart_review_window (all / week / 28d x all / category / product)
            cur.execute(
                """
                WITH base_reviews AS (
                    SELECT
                        r.review_id,
                        r.product_id,
                        r.category_id,
                        rr.has_text,
                        (COALESCE(r.review_created_at, rr.fetched_at) AT TIME ZONE 'Asia/Ho_Chi_Minh')::date AS eff_date,
                        date_trunc('week', COALESCE(r.review_created_at, rr.fetched_at) AT TIME ZONE 'Asia/Ho_Chi_Minh')::date AS week_start,
                        ap.prediction_id,
                        ap.status AS pred_status
                    FROM public.review r
                    JOIN public.review_revision rr ON rr.revision_id = r.current_revision_id
                    LEFT JOIN public.absa_prediction ap
                        ON ap.revision_id = rr.revision_id
                       AND ap.prediction_set_id = %s
                ),
                windowed AS (
                    SELECT 'all'::text AS window_type, NULL::date AS window_start,
                           category_id, product_id, has_text, prediction_id, pred_status
                    FROM base_reviews
                    UNION ALL
                    SELECT 'week'::text AS window_type, week_start AS window_start,
                           category_id, product_id, has_text, prediction_id, pred_status
                    FROM base_reviews
                    UNION ALL
                    SELECT '28d'::text AS window_type, (%s::date - 27) AS window_start,
                           category_id, product_id, has_text, prediction_id, pred_status
                    FROM base_reviews
                    WHERE eff_date BETWEEN (%s::date - 27) AND %s::date
                    UNION ALL
                    SELECT '28d'::text AS window_type, (%s::date - 55) AS window_start,
                           category_id, product_id, has_text, prediction_id, pred_status
                    FROM base_reviews
                    WHERE eff_date BETWEEN (%s::date - 55) AND (%s::date - 28)
                ),
                agg AS (
                    SELECT
                        window_type,
                        window_start,
                        CASE
                            WHEN GROUPING(category_id) = 1 AND GROUPING(product_id) = 1 THEN 'all'
                            WHEN GROUPING(category_id) = 0 AND GROUPING(product_id) = 1 THEN 'category'
                            ELSE 'product'
                        END AS scope,
                        category_id,
                        product_id,
                        COUNT(*)::integer AS review_count,
                        COUNT(*) FILTER (WHERE has_text)::integer AS text_review_count,
                        COUNT(*) FILTER (WHERE has_text AND pred_status = 'ok')::integer AS predicted_count,
                        COUNT(*) FILTER (WHERE has_text AND prediction_id IS NULL)::integer AS pending_count,
                        COUNT(*) FILTER (WHERE has_text AND prediction_id IS NOT NULL AND pred_status <> 'ok')::integer AS error_count
                    FROM windowed
                    GROUP BY window_type, window_start, GROUPING SETS ((), (category_id), (category_id, product_id))
                )
                INSERT INTO public.mart_review_window (
                    window_type, window_start, scope, category_id, product_id,
                    prediction_set_id, review_count, text_review_count,
                    predicted_count, pending_count, error_count, predicted_coverage,
                    data_as_of, run_id
                )
                SELECT
                    window_type,
                    window_start,
                    scope,
                    category_id,
                    product_id,
                    %s,
                    review_count,
                    text_review_count,
                    predicted_count,
                    pending_count,
                    error_count,
                    CASE WHEN text_review_count = 0 THEN NULL
                         ELSE predicted_count::double precision / text_review_count END,
                    %s,
                    %s
                FROM agg;
                """,
                (
                    prediction_set_id,
                    anchor_date, anchor_date, anchor_date,
                    anchor_date, anchor_date, anchor_date,
                    prediction_set_id, data_as_of, run_id,
                ),
            )
            n_mrw = cur.rowcount

            # 2. mart_aspect_window (only valid text reviews with absa_prediction.status = 'ok')
            cur.execute(
                """
                WITH aspect_events AS (
                    SELECT
                        r.product_id,
                        r.category_id,
                        aa.aspect_id,
                        aa.sentiment,
                        (COALESCE(r.review_created_at, rr.fetched_at) AT TIME ZONE 'Asia/Ho_Chi_Minh')::date AS eff_date,
                        date_trunc('week', COALESCE(r.review_created_at, rr.fetched_at) AT TIME ZONE 'Asia/Ho_Chi_Minh')::date AS week_start
                    FROM public.review r
                    JOIN public.review_revision rr ON rr.revision_id = r.current_revision_id
                    JOIN public.absa_prediction ap
                        ON ap.revision_id = rr.revision_id
                       AND ap.prediction_set_id = %s
                       AND ap.status = 'ok'
                    JOIN public.absa_aspect aa ON aa.prediction_id = ap.prediction_id
                    WHERE rr.has_text = true
                ),
                windowed AS (
                    SELECT 'all'::text AS window_type, NULL::date AS window_start,
                           category_id, product_id, aspect_id, sentiment
                    FROM aspect_events
                    UNION ALL
                    SELECT 'week'::text AS window_type, week_start AS window_start,
                           category_id, product_id, aspect_id, sentiment
                    FROM aspect_events
                    UNION ALL
                    SELECT '28d'::text AS window_type, (%s::date - 27) AS window_start,
                           category_id, product_id, aspect_id, sentiment
                    FROM aspect_events
                    WHERE eff_date BETWEEN (%s::date - 27) AND %s::date
                    UNION ALL
                    SELECT '28d'::text AS window_type, (%s::date - 55) AS window_start,
                           category_id, product_id, aspect_id, sentiment
                    FROM aspect_events
                    WHERE eff_date BETWEEN (%s::date - 55) AND (%s::date - 28)
                ),
                agg AS (
                    SELECT
                        window_type,
                        window_start,
                        CASE
                            WHEN GROUPING(category_id) = 1 AND GROUPING(product_id) = 1 THEN 'all'
                            WHEN GROUPING(category_id) = 0 AND GROUPING(product_id) = 1 THEN 'category'
                            ELSE 'product'
                        END AS scope,
                        category_id,
                        product_id,
                        aspect_id,
                        COUNT(*)::integer AS mention_count,
                        COUNT(*) FILTER (WHERE sentiment = 'negative')::integer AS negative_count
                    FROM windowed
                    GROUP BY window_type, window_start, aspect_id, GROUPING SETS ((), (category_id), (category_id, product_id))
                )
                INSERT INTO public.mart_aspect_window (
                    window_type, window_start, scope, category_id, product_id,
                    aspect_id, prediction_set_id, text_review_count,
                    mention_count, negative_count, negative_rate, complaint_prevalence,
                    data_as_of, run_id
                )
                SELECT
                    a.window_type,
                    a.window_start,
                    a.scope,
                    a.category_id,
                    a.product_id,
                    a.aspect_id,
                    %s,
                    b.text_review_count,
                    a.mention_count,
                    a.negative_count,
                    CASE WHEN a.mention_count = 0 THEN NULL
                         ELSE a.negative_count::double precision / a.mention_count END,
                    CASE WHEN b.text_review_count = 0 THEN NULL
                         ELSE a.negative_count::double precision / b.text_review_count END,
                    %s,
                    %s
                FROM agg a
                -- So khớp NULL bằng COALESCE thay vì IS NOT DISTINCT FROM: Postgres không hash join được
                -- IS NOT DISTINCT FROM -> so từng cặp dòng (~3 phút trên Neon); COALESCE -> hash join (~6 giây).
                JOIN public.mart_review_window b
                    ON b.prediction_set_id = %s
                   AND b.window_type = a.window_type
                   AND COALESCE(b.window_start, '-infinity'::date) = COALESCE(a.window_start, '-infinity'::date)
                   AND b.scope = a.scope
                   AND COALESCE(b.category_id, '') = COALESCE(a.category_id, '')
                   AND COALESCE(b.product_id, -1) = COALESCE(a.product_id, -1);
                """,
                (
                    prediction_set_id,
                    anchor_date, anchor_date, anchor_date,
                    anchor_date, anchor_date, anchor_date,
                    prediction_set_id, data_as_of, run_id,
                    prediction_set_id,
                ),
            )
            n_maw = cur.rowcount

            # 3. alert = danh sách việc cần làm (xem ALERT_* và ACTION_BY_ASPECT ở đầu file)
            #    - support_n = số lượt nhắc aspect (mention_count), không phải số review có text
            #    - baseline = tổng chê / tổng lượt nhắc của 28 ngày trước kỳ (4 tuần trước, hoặc kỳ 28 ngày trước)
            #    - chỉ 8 tuần gần nhất đã đủ ngày + kỳ 28 ngày hiện tại; bỏ tuần đang dở
            #    - safety_hazard có lời chê -> emerging ngay (Kiểm tra gấp), không chờ đủ mẫu
            last_complete_week = anchor_date + timedelta(days=1) - timedelta(days=(anchor_date + timedelta(days=1)).weekday()) - timedelta(days=7)
            cur.execute(
                """
                WITH actions AS (
                    SELECT * FROM unnest(%(action_aspects)s::text[], %(action_texts)s::text[]) AS t(aspect_id, action)
                ),
                scoped AS (
                    SELECT
                        window_type, window_start, scope, category_id, product_id, aspect_id,
                        mention_count AS support_n,
                        negative_count,
                        negative_rate,
                        SUM(negative_count) OVER w AS baseline_neg,
                        SUM(mention_count) OVER w AS baseline_n
                    FROM public.mart_aspect_window
                    WHERE prediction_set_id = %(ps)s
                      AND window_type IN ('week', '28d')
                      AND scope IN ('category', 'product')
                      AND window_start IS NOT NULL
                    WINDOW w AS (
                        PARTITION BY window_type, scope, category_id, product_id, aspect_id
                        ORDER BY window_start
                        RANGE BETWEEN INTERVAL '28 days' PRECEDING AND INTERVAL '1 day' PRECEDING
                    )
                ),
                recent AS (
                    SELECT
                        *,
                        baseline_neg::double precision / NULLIF(baseline_n, 0) AS baseline_rate,
                        CASE scope WHEN 'product' THEN %(min_n_product)s ELSE %(min_n_category)s END AS min_n,
                        CASE scope WHEN 'product' THEN %(min_neg_product)s ELSE %(min_neg_category)s END AS min_neg
                    FROM scoped
                    WHERE (window_type = 'week' AND window_start BETWEEN %(lcw)s::date - 7 * (%(weeks)s - 1) AND %(lcw)s::date)
                       OR (window_type = '28d' AND window_start = %(anchor)s::date - 27)
                ),
                classified AS (
                    SELECT
                        *,
                        negative_count - support_n * COALESCE(baseline_rate, 0) AS excess,
                        CASE
                            WHEN aspect_id = 'safety_hazard' THEN 'urgent'
                            WHEN support_n < min_n OR negative_count < min_neg THEN 'insufficient'
                            WHEN COALESCE(baseline_n, 0) >= min_n
                                 AND negative_rate - baseline_rate >= 0.05
                                 AND (baseline_rate = 0 OR negative_rate / baseline_rate >= 1.5)
                                 AND negative_count - support_n * baseline_rate >= %(min_excess)s
                                THEN 'act'
                            WHEN COALESCE(baseline_n, 0) >= min_n
                                 AND negative_rate - baseline_rate >= 0.03
                                THEN 'watch'
                        END AS tier
                    FROM recent
                    WHERE negative_count > 0
                )
                INSERT INTO public.alert (
                    window_type, window_start, scope, category_id, product_id,
                    aspect_id, prediction_set_id, support_n, negative_count,
                    negative_rate, baseline_rate, status, reason, data_as_of, run_id
                )
                SELECT
                    c.window_type, c.window_start, c.scope, c.category_id, c.product_id,
                    c.aspect_id, %(ps)s, c.support_n, c.negative_count,
                    c.negative_rate, c.baseline_rate,
                    CASE c.tier WHEN 'urgent' THEN 'emerging' WHEN 'act' THEN 'emerging'
                                WHEN 'watch' THEN 'watch' ELSE 'insufficient_sample' END,
                    CASE c.tier WHEN 'urgent' THEN '[Kiểm tra gấp] ' WHEN 'act' THEN '[Cần xử lý] '
                                WHEN 'watch' THEN '[Theo dõi] ' ELSE '[Chưa đủ mẫu] ' END
                    || c.negative_count || '/' || c.support_n || ' lượt nhắc là chê ('
                    || ROUND((c.negative_rate * 100)::numeric) || '%%'
                    || COALESCE(CASE c.window_type WHEN 'week' THEN ', 4 tuần trước ' ELSE ', 28 ngày trước ' END
                                || ROUND((c.baseline_rate * 100)::numeric) || '%%', '')
                    || CASE WHEN c.excess >= 1 THEN ', vượt ~' || ROUND(c.excess::numeric) || ' lời chê' ELSE '' END
                    || '). '
                    || CASE WHEN c.tier = 'insufficient'
                            THEN 'Cần ≥ ' || c.min_n || ' lượt nhắc và ≥ ' || c.min_neg || ' lời chê mới đánh giá; hiện chỉ theo dõi.'
                            ELSE COALESCE(a.action, 'Đọc các review chê để xác định nguyên nhân.') END,
                    %(data_as_of)s,
                    %(run_id)s
                FROM classified c
                LEFT JOIN actions a ON a.aspect_id = c.aspect_id
                WHERE c.tier IS NOT NULL;
                """,
                {
                    "ps": prediction_set_id,
                    "lcw": last_complete_week,
                    "anchor": anchor_date,
                    "weeks": ALERT_RECENT_WEEKS,
                    "min_n_product": ALERT_MIN_MENTIONS["product"],
                    "min_n_category": ALERT_MIN_MENTIONS["category"],
                    "min_neg_product": ALERT_MIN_NEGATIVES["product"],
                    "min_neg_category": ALERT_MIN_NEGATIVES["category"],
                    "min_excess": ALERT_MIN_EXCESS,
                    "action_aspects": list(ACTION_BY_ASPECT),
                    "action_texts": list(ACTION_BY_ASPECT.values()),
                    "data_as_of": data_as_of,
                    "run_id": run_id,
                },
            )
            n_alert = cur.rowcount

            total_out = n_mrw + n_maw + n_alert
            cur.execute(
                """
                UPDATE public.pipeline_run
                SET status = 'success',
                    finished_at = now(),
                    data_as_of = %s,
                    rows_in = %s,
                    rows_out = %s,
                    note = %s
                WHERE run_id = %s;
                """,
                (
                    data_as_of,
                    rows_in,
                    total_out,
                    f"ps={prediction_set_id}; mrw={n_mrw}, maw={n_maw}, alert={n_alert}, anchor={anchor_date}",
                    run_id,
                ),
            )
        conn.commit()
        return {"run_id": run_id, "mrw": n_mrw, "maw": n_maw, "alert": n_alert, "rows_in": rows_in}
    except Exception as exc:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE public.pipeline_run
                SET status = 'failed', finished_at = now(), note = %s
                WHERE run_id = %s;
                """,
                (str(exc)[:500], run_id),
            )
        conn.commit()
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync de_lakehouse Silver -> public tables & publish Gold.")
    parser.add_argument("--pg-dsn", default=os.getenv("POSTGRES_DSN", config.POSTGRES_DSN))
    parser.add_argument(
        "--silver-dsn",
        default=os.getenv("SILVER_DSN"),
        help="Database holding de_lakehouse Silver when it differs from --pg-dsn "
        "(e.g. local Docker while --pg-dsn is Supabase). Default: same database as --pg-dsn.",
    )
    parser.add_argument("--prediction-set-id", default=None)
    parser.add_argument(
        "--replace-seed",
        action="store_true",
        help="DANGER: TRUNCATE all public business tables, including Role 3 ABSA results, before loading. "
        "Local dev databases only; never on the shared Supabase database.",
    )
    parser.add_argument(
        "--mode",
        choices=SYNC_MODES,
        default="backfill",
        help="backfill: đồng bộ toàn bộ Silver (mặc định). replay: chỉ review live/replay mới -> nhanh, dùng cho demo.",
    )
    parser.add_argument(
        "--gold-only",
        action="store_true",
        help="Skip Silver->public sync and only recompute Gold marts (useful after Role 3 loads ABSA).",
    )
    args = parser.parse_args()

    with psycopg.connect(args.pg_dsn) as conn:
        ps_id = get_active_prediction_set(conn, args.prediction_set_id)
        if not args.gold_only:
            silver_table = SILVER_TABLE
            if args.silver_dsn and args.silver_dsn != args.pg_dsn:
                n_stage = stage_silver_from(args.silver_dsn, conn, args.mode == "replay")
                silver_table = STAGE_TABLE
                print(f"[STAGE] copied {n_stage} Silver rows from --silver-dsn into a temp table")
            n_prod, n_rev = sync_silver_to_public_operational(conn, args.replace_seed, silver_table, args.mode)
            if silver_table == STAGE_TABLE:
                with conn.cursor() as cur:
                    cur.execute(f"DROP TABLE IF EXISTS {STAGE_TABLE}")
                conn.commit()
            print(f"[SYNC] public.dim_product={n_prod}, public.review={n_rev}")

        stats = build_and_publish_gold(conn, ps_id)
        print(
            f"[GOLD] run_id={stats['run_id']} | prediction_set={ps_id} | "
            f"rows_in={stats['rows_in']} | mart_review_window={stats['mrw']} | "
            f"mart_aspect_window={stats['maw']} | alert={stats['alert']}"
        )


if __name__ == "__main__":
    main()
