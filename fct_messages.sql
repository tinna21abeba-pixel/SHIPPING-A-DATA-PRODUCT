-- models/marts/fct_messages.sql
-- ================================
-- FACT TABLE: fct_messages
--
-- The grain of this table is one row per unique Telegram message.
-- It acts as the central hub of the star schema, containing:
--   • Degenerate dimension: message_id (natural key kept for traceability)
--   • Foreign keys to dim_channels (channel_key) and dim_dates (date_key)
--   • Measures: views, forwards, message_length
--   • Semi-additive flags: has_image, has_media
--   • Payload: message_text (kept for keyword/NLP analysis)
--
-- NOTE: message_text is retained as an analytical attribute — in practice,
-- very long texts may be moved to a separate document store and replaced
-- with a surrogate here to keep the fact table narrow.
--
-- Materialisation: TABLE

WITH staged AS (

    SELECT
        message_id,
        channel_name,
        message_date,
        message_date_key,
        message_text,
        message_length,
        has_media,
        has_image,
        views,
        forwards
    FROM {{ ref('stg_telegram_messages') }}

),

-- ── Resolve channel foreign key from dim_channels ─────────────────────────
channels AS (

    SELECT
        channel_key,
        channel_name
    FROM {{ ref('dim_channels') }}

),

-- ── Resolve date foreign key from dim_dates ───────────────────────────────
dates AS (

    SELECT
        date_key,
        full_date
    FROM {{ ref('dim_dates') }}

),

-- ── Join staged data to dimensions ────────────────────────────────────────
joined AS (

    SELECT
        -- ── Degenerate dimension (natural key) ─────────────────────────────
        s.message_id,

        -- ── Foreign keys ──────────────────────────────────────────────────
        c.channel_key,
        d.date_key,

        -- ── Timestamp (retained for sub-day time analysis) ────────────────
        s.message_date,

        -- ── Message payload ───────────────────────────────────────────────
        s.message_text,
        s.message_length,

        -- ── Media flags ───────────────────────────────────────────────────
        s.has_media,
        s.has_image,

        -- ── Additive measures ─────────────────────────────────────────────
        COALESCE(s.views,    0)     AS views,
        COALESCE(s.forwards, 0)     AS forwards

    FROM staged s

    -- Inner joins to dimension tables ensure referential integrity;
    -- messages that cannot be resolved to a channel or date are excluded
    -- (this should never happen given how dim_channels and dim_dates are built,
    -- but the join guards against future data anomalies).
    INNER JOIN channels c
        ON s.channel_name = c.channel_name

    INNER JOIN dates d
        ON s.message_date_key = d.full_date

),

final AS (

    SELECT
        -- Natural key first for readability in exploration tools
        message_id,

        -- Foreign keys
        channel_key,
        date_key,

        -- Temporal
        message_date,

        -- Content
        message_text,
        message_length,

        -- Flags
        has_media,
        has_image,

        -- Measures
        views,
        forwards

    FROM joined

)

SELECT * FROM final
