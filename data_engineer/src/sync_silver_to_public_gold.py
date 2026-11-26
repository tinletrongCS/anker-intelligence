from __future__ import annotations

import argparse
import os
import sys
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


def sync_silver_to_public_operational(conn: psycopg.Connection, replace_business_tables: bool) -> tuple[int, int]:
    """Upsert de_lakehouse.silver_reviews_clean into public.dim_product, public.review, public.review_revision."""
    with conn.cursor() as cur:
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

        # 1. Upsert dim_product (choose dominant category_id per parent_asin to keep product-category 1:1)
        cur.execute(
            """
            WITH prod_ranked AS (
                SELECT
                    parent_asin,
                    product_key,
                    category_id,
                    COALESCE(NULLIF(TRIM(MAX(product_title)), ''), 'Anker Product ' || parent_asin) AS product_name,
                    COUNT(*) AS cnt,
                    ROW_NUMBER() OVER (PARTITION BY parent_asin ORDER BY COUNT(*) DESC, category_id ASC) AS rn
                FROM de_lakehouse.silver_reviews_clean
                GROUP BY parent_asin, product_key, category_id
            )
            INSERT INTO public.dim_product (product_key, category_id, product_name, sku)
            SELECT product_key, category_id, product_name, parent_asin
            FROM prod_ranked
            WHERE rn = 1
            ON CONFLICT (product_key) DO UPDATE SET
                category_id = EXCLUDED.category_id,
                product_name = EXCLUDED.product_name,
                sku = EXCLUDED.sku;
            """
        )

        # 2. Upsert review (join dim_product to resolve internal product_id & keep category_id aligned)
        cur.execute(
            """
            INSERT INTO public.review (review_key, product_id, category_id, review_created_at)
            SELECT
                s.review_key,
                dp.product_id,
                dp.category_id,
                s.review_created_at
            FROM de_lakehouse.silver_reviews_clean s
            JOIN public.dim_product dp ON dp.product_key = s.product_key
            ON CONFLICT (review_key) DO UPDATE SET
                product_id = EXCLUDED.product_id,
                category_id = EXCLUDED.category_id,
                review_created_at = COALESCE(EXCLUDED.review_created_at, public.review.review_created_at),
                updated_at = now();
            """
        )

        # 3. Upsert review_revision (has_text is GENERATED ALWAYS - never insert it)
        cur.execute(
            """
            INSERT INTO public.review_revision (
                review_id, content_hash, "text", rating, fetched_at, ingest_mode, first_event_id
            )
            SELECT
                r.review_id,
                md5(COALESCE(NULLIF(TRIM(s.full_text_for_nlp), ''), NULLIF(TRIM(s.review_text_clean), ''), '')),
                COALESCE(NULLIF(TRIM(s.full_text_for_nlp), ''), NULLIF(TRIM(s.review_text_clean), '')),
                CASE WHEN s.rating BETWEEN 1 AND 5 THEN s.rating::smallint ELSE NULL END,
                COALESCE(s.fetched_at, s.review_created_at, now()),
                'backfill',
                s.event_id
            FROM de_lakehouse.silver_reviews_clean s
            JOIN public.review r ON r.review_key = s.review_key
            ON CONFLICT (review_id, content_hash) DO NOTHING;
            """
        )

        # 4. Point review.current_revision_id to latest revision
        cur.execute(
            """
            WITH latest_rev AS (
                SELECT DISTINCT ON (review_id)
                    review_id,
                    revision_id
                FROM public.review_revision
                ORDER BY review_id, fetched_at DESC, revision_id DESC
            )
            UPDATE public.review r
            SET current_revision_id = lr.revision_id,
                updated_at = now()
            FROM latest_rev lr
            WHERE r.review_id = lr.review_id
              AND r.current_revision_id IS DISTINCT FROM lr.revision_id;
            """
        )

        cur.execute("SELECT COUNT(*) FROM public.dim_product;")
        n_prod = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM public.review;")
        n_rev = cur.fetchone()[0]

    conn.commit()
    return n_prod, n_rev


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
                JOIN public.mart_review_window b
                    ON b.prediction_set_id = %s
                   AND b.window_type = a.window_type
                   AND b.window_start IS NOT DISTINCT FROM a.window_start
                   AND b.scope = a.scope
                   AND b.category_id IS NOT DISTINCT FROM a.category_id
                   AND b.product_id IS NOT DISTINCT FROM a.product_id;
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

            # 3. alert (week & 28d, scope category & product, status IN emerging/watch/insufficient_sample)
            cur.execute(
                """
                WITH scoped AS (
                    SELECT
                        window_type,
                        window_start,
                        scope,
                        category_id,
                        product_id,
                        aspect_id,
                        text_review_count AS support_n,
                        mention_count,
                        negative_count,
                        negative_rate,
                        AVG(negative_rate) OVER (
                            PARTITION BY window_type, scope, category_id, product_id, aspect_id
                            ORDER BY window_start
                            ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING
                        ) AS baseline_rate,
                        COUNT(negative_rate) OVER (
                            PARTITION BY window_type, scope, category_id, product_id, aspect_id
                            ORDER BY window_start
                            ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING
                        ) AS baseline_windows,
                        SUM(text_review_count) OVER (
                            PARTITION BY window_type, scope, category_id, product_id, aspect_id
                            ORDER BY window_start
                            ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING
                        ) AS baseline_support_n
                    FROM public.mart_aspect_window
                    WHERE prediction_set_id = %s
                      AND window_type IN ('week', '28d')
                      AND scope IN ('category', 'product')
                      AND window_start IS NOT NULL
                ),
                classified AS (
                    SELECT
                        *,
                        CASE
                            WHEN support_n < 20 OR negative_count < 5 THEN 'insufficient_sample'
                            WHEN baseline_rate IS NOT NULL
                                 AND baseline_windows >= 1
                                 AND COALESCE(baseline_support_n, 0) >= 20
                                 AND (negative_rate - baseline_rate) >= 0.05
                                 AND (baseline_rate = 0 OR negative_rate / baseline_rate >= 1.5)
                                THEN 'emerging'
                            WHEN baseline_rate IS NOT NULL
                                 AND (negative_rate - baseline_rate) >= 0.03
                                THEN 'watch'
                            ELSE NULL
                        END AS alert_status
                    FROM scoped
                    WHERE negative_count > 0
                )
                INSERT INTO public.alert (
                    window_type, window_start, scope, category_id, product_id,
                    aspect_id, prediction_set_id, support_n, negative_count,
                    negative_rate, baseline_rate, status, reason, data_as_of, run_id
                )
                SELECT
                    window_type,
                    window_start,
                    scope,
                    category_id,
                    product_id,
                    aspect_id,
                    %s,
                    support_n,
                    negative_count,
                    negative_rate,
                    baseline_rate,
                    alert_status,
                    CASE
                        WHEN alert_status = 'emerging' THEN
                            'Negative rate rose to ' || ROUND((negative_rate * 100)::numeric, 1)
                            || '%% vs ' || ROUND((baseline_rate * 100)::numeric, 1)
                            || '%% baseline (N=' || support_n || ', neg=' || negative_count || ').'
                        WHEN alert_status = 'watch' THEN
                            'Negative rate increased to ' || ROUND((negative_rate * 100)::numeric, 1)
                            || '%% vs ' || ROUND((baseline_rate * 100)::numeric, 1)
                            || '%% baseline (N=' || support_n || ').'
                        ELSE
                            'Sample below threshold (N=' || support_n || ' < 20 or neg=' || negative_count || ' < 5); watch only.'
                    END,
                    %s,
                    %s
                FROM classified
                WHERE alert_status IS NOT NULL;
                """,
                (prediction_set_id, prediction_set_id, data_as_of, run_id),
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
    parser.add_argument("--prediction-set-id", default=None)
    parser.add_argument(
        "--replace-seed",
        action="store_true",
        help="Truncate public business tables before loading real Anker Silver data (removes dev seed).",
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
            n_prod, n_rev = sync_silver_to_public_operational(conn, args.replace_seed)
            print(f"[SYNC] public.dim_product={n_prod}, public.review={n_rev}")

        stats = build_and_publish_gold(conn, ps_id)
        print(
            f"[GOLD] run_id={stats['run_id']} | prediction_set={ps_id} | "
            f"rows_in={stats['rows_in']} | mart_review_window={stats['mrw']} | "
            f"mart_aspect_window={stats['maw']} | alert={stats['alert']}"
        )


if __name__ == "__main__":
    main()
