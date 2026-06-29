-- models/staging/stg_telegram_messages.sql
-- ==========================================
-- STAGING LAYER: Clean and standardise raw Telegram message data.
--
-- Responsibilities:
--   1. Cast columns to correct data types (timestamps, integers, booleans).
--   2. Apply consistent snake_case column naming.
--   3. Derive computed fields: message_length, has_image.
--   4. Filter out structurally invalid records (null message_id, null channel).
--   5. Normalise timezone: all timestamps stored as UTC.
--
-- Source: raw.telegram_messages  (populated by scripts/load_to_postgres.py)
-- Target: staging schema (materialised as a VIEW — refreshed on every dbt run) 

WITH source AS (

    SELECT
        message_id,
        channel_name,
        message_date,
        message_text,
        has_media,
        image_path,
        views,
        forwards
    FROM {{ source('raw', 'telegram_messages') }}

),

cleaned AS (

    SELECT
        -- ── Identity ──────────────────────────────────────────────────────
        CAST(message_id   AS BIGINT)    AS message_id,
        TRIM(channel_name)              AS channel_name,

        -- ── Temporal ─────────────────────────────────────────────────────
        -- Convert to UTC and truncate microseconds for consistency
        CAST(
            message_date AT TIME ZONE 'UTC'
            AS TIMESTAMP WITH TIME ZONE
        )                               AS message_date,

        -- Extract the calendar date for joining to dim_dates
        CAST(message_date AS DATE)      AS message_date_key,

        -- ── Content ───────────────────────────────────────────────────────
        -- Coerce empty strings to NULL so downstream null tests are reliable
        NULLIF(TRIM(message_text), '')  AS message_text,

        -- Derived: character length of the cleaned text (NULL-safe)
        LENGTH(NULLIF(TRIM(message_text), ''))
                                        AS message_length,

        -- ── Media flags ───────────────────────────────────────────────────
        CAST(has_media AS BOOLEAN)      AS has_media,

        -- has_image is TRUE only when a local image path was recorded,
        -- providing a more reliable signal than has_media alone
        CASE
            WHEN image_path IS NOT NULL
             AND TRIM(image_path) <> ''
            THEN TRUE
            ELSE FALSE
        END                             AS has_image,

        NULLIF(TRIM(image_path), '')    AS image_path,

        -- ── Engagement metrics ────────────────────────────────────────────
        -- Guard against negative counts that violate business logic
        CASE
            WHEN CAST(views    AS INTEGER) >= 0 THEN CAST(views    AS INTEGER)
            ELSE NULL
        END                             AS views,

        CASE
            WHEN CAST(forwards AS INTEGER) >= 0 THEN CAST(forwards AS INTEGER)
            ELSE NULL
        END                             AS forwards

    FROM source

    -- ── Data quality filters ──────────────────────────────────────────────
    WHERE
        -- Drop records with no identity (cannot be keyed or joined)
        message_id   IS NOT NULL
        AND channel_name IS NOT NULL
        AND TRIM(channel_name) <> ''
        -- Drop records with no temporal anchor (cannot join to dim_dates)
        AND message_date IS NOT NULL
        -- Drop records set in the future (scraper/API clock skew artefacts)
        AND CAST(message_date AS DATE) <= CURRENT_DATE

)

SELECT * FROM cleaned   
       
       