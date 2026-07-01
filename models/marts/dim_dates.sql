-- models/marts/dim_dates.sql
-- ============================
-- DIMENSION: dim_dates
--
-- A complete date spine covering every calendar day observed in the staging
-- data plus a configurable buffer. Pre-computed calendar attributes eliminate
-- expensive EXTRACT() calls at query time and ensure consistent date logic
-- across all analytical queries.
--
-- Columns of interest:
--   date_key      → surrogate integer key in YYYYMMDD format (e.g. 20240315)
--   full_date     → actual DATE value for range filters
--   day_of_week   → 1 (Mon) … 7 (Sun) per ISO 8601
--   day_name      → 'Monday', 'Tuesday', …
--   week_of_year  → ISO week number 1–53
--   month         → 1–12
--   month_name    → 'January', …, 'December'
--   quarter       → 1–4
--   year          → calendar year
--   is_weekend    → TRUE for Saturday and Sunday
--
-- Materialisation: TABLE — generated once, referenced by fct_messages as FK.

WITH

date_boundaries AS (

    SELECT
        MIN(message_date_key)   AS min_date,
        MAX(message_date_key)   AS max_date
    FROM {{ ref('stg_telegram_messages') }}

),

date_spine AS (

    SELECT
        CAST(
            generate_series(
                (SELECT min_date FROM date_boundaries),
                (SELECT max_date FROM date_boundaries),
                INTERVAL '1 day'
            ) AS DATE
        ) AS full_date

),

enriched AS (

    SELECT
        full_date,

        -- ── Integer surrogate key in YYYYMMDD format ───────────────────────
        CAST(TO_CHAR(full_date, 'YYYYMMDD') AS INTEGER)     AS date_key,

        -- ── Day-level attributes ──────────────────────────────────────────
        EXTRACT(DOW FROM full_date)::INTEGER                AS day_of_week_sun0,  -- 0=Sun,6=Sat
        CASE EXTRACT(DOW FROM full_date)::INTEGER
            WHEN 0 THEN 7
            ELSE        EXTRACT(DOW FROM full_date)::INTEGER
        END                                                 AS day_of_week,

        TO_CHAR(full_date, 'Day')                           AS day_name,

        EXTRACT(DAY FROM full_date)::INTEGER                AS day_of_month,

        -- ── Week-level attributes ─────────────────────────────────────────
        EXTRACT(WEEK FROM full_date)::INTEGER               AS week_of_year,

        -- ── Month-level attributes ────────────────────────────────────────
        EXTRACT(MONTH FROM full_date)::INTEGER              AS month,
        TO_CHAR(full_date, 'Month')                         AS month_name,
        TO_CHAR(full_date, 'Mon')                           AS month_short,

        -- ── Quarter and year ──────────────────────────────────────────────
        EXTRACT(QUARTER FROM full_date)::INTEGER            AS quarter,
        EXTRACT(YEAR   FROM full_date)::INTEGER             AS year,

        -- ── Convenience flags ─────────────────────────────────────────────
        CASE
            WHEN EXTRACT(DOW FROM full_date) IN (0, 6) THEN TRUE
            ELSE FALSE
        END                                                 AS is_weekend

    FROM date_spine

),

final AS (

    SELECT
        date_key,
        full_date,
        day_of_week,
        TRIM(day_name)              AS day_name,
        day_of_month,
        week_of_year,
        month,
        TRIM(month_name)            AS month_name,
        TRIM(month_short)           AS month_short,
        quarter,
        year,
        is_weekend
    FROM enriched

)

SELECT * FROM final
ORDER BY date_key
