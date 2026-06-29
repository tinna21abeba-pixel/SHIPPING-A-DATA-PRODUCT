-- models/marts/dim_channels.sql
-- ================================
-- DIMENSION: dim_channels
--
-- One row per unique Telegram channel observed in the data.
-- Includes a surrogate key, a manually curated channel_type classification,
-- and pre-aggregated analytical attributes (total posts, avg views, date range).
--
-- Surrogate key strategy: md5 hash of the natural key (channel_name) cast to
-- UUID — stable, deterministic, and join-safe across environments.
--
-- Materialisation: TABLE (refreshed on each dbt run, backed by a full replace)

WITH channel_stats AS (

    SELECT
        channel_name,

        -- ── Aggregated engagement metrics ─────────────────────────────────
        COUNT(*)                                    AS total_posts,
        ROUND(AVG(views)::NUMERIC, 2)               AS avg_views,
        ROUND(AVG(forwards)::NUMERIC, 2)            AS avg_forwards,

        -- ── Activity window ───────────────────────────────────────────────
        MIN(message_date)                           AS first_post_date,
        MAX(message_date)                           AS last_post_date,

        -- ── Content mix ───────────────────────────────────────────────────
        SUM(CASE WHEN has_image THEN 1 ELSE 0 END) AS total_images

    FROM {{ ref('stg_telegram_messages') }}
    GROUP BY channel_name

),

with_classification AS (

    SELECT
        channel_name,
        total_posts,
        avg_views,
        avg_forwards,
        first_post_date,
        last_post_date,
        total_images,

        -- ── Channel type classification ───────────────────────────────────
        -- Manually curated lookup; extend this CASE as new channels are added.
        CASE channel_name
            WHEN 'CheMedTelegram'   THEN 'Medical'
            WHEN 'LobeliaCosmetics' THEN 'Cosmetics'
            WHEN 'TikvahPharma'     THEN 'Pharmaceutical'
            ELSE                         'Other'
        END AS channel_type

    FROM channel_stats

),

final AS (

    SELECT
        -- ── Surrogate key ─────────────────────────────────────────────────
        -- Deterministic MD5 hash ensures the same SK across dbt runs
        MD5(channel_name)::UUID                     AS channel_key,

        -- ── Natural / descriptive attributes ─────────────────────────────
        channel_name,
        channel_type,

        -- ── Temporal attributes ───────────────────────────────────────────
        CAST(first_post_date AS DATE)               AS first_post_date,
        CAST(last_post_date  AS DATE)               AS last_post_date,

        -- Active span in days — useful for normalising post frequency
        CAST(
            last_post_date::DATE - first_post_date::DATE
            AS INTEGER
        )                                           AS active_days,

        -- ── Engagement metrics ────────────────────────────────────────────
        total_posts,
        total_images,
        avg_views,
        avg_forwards,

        -- Percentage of posts containing an image
        ROUND(
            (total_images::NUMERIC / NULLIF(total_posts, 0)) * 100,
            2
        )                                           AS pct_posts_with_image

    FROM with_classification

)

SELECT * FROM final
