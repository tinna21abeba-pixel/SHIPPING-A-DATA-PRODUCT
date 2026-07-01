-- models/marts/fct_image_detections.sql
-- ====================================
-- FACT TABLE: fct_image_detections
--
-- Enriched image-level fact table that links YOLO detection output to
-- cleaned Telegram message metadata.
--
-- The table enables analysis of visual content by message and channel,
-- including category-level breakdowns and performance comparisons.

WITH raw_detections AS (

    SELECT
        message_id,
        channel_name,
        image_path,
        detected_class,
        confidence_score,
        image_category
    FROM {{ source('raw', 'yolo_detections') }}

),

channel_keys AS (

    SELECT
        channel_key,
        channel_name
    FROM {{ ref('dim_channels') }}

),

message_refs AS (

    SELECT
        f.message_id,
        f.channel_key,
        f.date_key
    FROM {{ ref('fct_messages') }} AS f

),

joined AS (

    SELECT
        d.message_id,
        c.channel_key,
        m.date_key,
        d.image_path,
        d.detected_class,
        d.confidence_score,
        d.image_category
    FROM raw_detections AS d
    JOIN channel_keys AS c
        ON LOWER(d.channel_name) = LOWER(c.channel_name)
    JOIN message_refs AS m
        ON m.message_id = d.message_id
       AND m.channel_key = c.channel_key

)

SELECT * FROM joined
