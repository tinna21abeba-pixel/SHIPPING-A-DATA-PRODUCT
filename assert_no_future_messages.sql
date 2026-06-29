-- tests/assert_no_future_messages.sql
-- =====================================
-- CUSTOM DATA TEST: No Future Messages
--
-- Business Rule:
--   A Telegram message cannot have been posted in the future. Any record
--   with a message_date strictly greater than the current UTC timestamp
--   indicates a clock skew artefact in the Telegram API response or a
--   data loading error.
--
-- Pass condition: This query must return ZERO rows.
-- If any rows are returned, dbt test will FAIL and report the offending
-- message_ids so engineers can investigate the source records.
--
-- Scope: Applies to the staging layer (before dimensional modelling) to
-- catch bad data as early as possible in the pipeline.

SELECT
    message_id,
    channel_name,
    message_date,
    NOW() AT TIME ZONE 'UTC'    AS current_utc,
    message_date - NOW()        AS time_ahead_of_now

FROM {{ ref('stg_telegram_messages') }}

WHERE
    -- A 5-minute tolerance accommodates minor Telegram API timestamp drift
    message_date > (NOW() AT TIME ZONE 'UTC' + INTERVAL '5 minutes')
