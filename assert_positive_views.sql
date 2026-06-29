-- tests/assert_positive_views.sql
-- ==================================
-- CUSTOM DATA TEST: Non-Negative View Counts
--
-- Business Rule:
--   A Telegram message's view count is a cumulative counter that starts at
--   zero and only increases over time. A negative view count is physically
--   impossible and indicates either a scraping bug (e.g., integer overflow
--   or sign flip during type casting) or a corrupt source record.
--
-- Pass condition: This query must return ZERO rows.
-- If any rows are returned, dbt test will FAIL, surfacing the message_ids
-- and their invalid view values for investigation.
--
-- Note on NULLs:
--   NULL views are PERMITTED — they represent messages where the Telegram API
--   did not expose view counts (common for forwarded messages in some channel
--   configurations). This test targets explicitly negative values only.

SELECT
    message_id,
    channel_name,
    message_date,
    views               AS invalid_view_count

FROM {{ ref('stg_telegram_messages') }}

WHERE
    -- Only flag explicitly negative values; NULL is acceptable
    views IS NOT NULL
    AND views < 0
