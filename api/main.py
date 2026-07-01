"""FastAPI application exposing analytical endpoints for the Telegram data warehouse."""

from fastapi import FastAPI, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from .database import get_connection, table_exists
from .schemas import (
    ChannelActivityResponse,
    ChannelActivitySummary,
    ChannelTrendRow,
    ImageCategoryBreakdown,
    MessageResult,
    ProductTerm,
    VisualContentResponse,
    VisualContentStats,
)


app = FastAPI(
    title="Telegram Medical Analytics API",
    version="0.1.0",
    description=(
        "Analytical FastAPI service exposing metrics from the Telegram medical "
        "message warehouse. Endpoints support top product terms, channel "
        "activity trends, keyword search, and visual content summaries."
    ),
)


@app.get("/api/reports/top-products", response_model=list[ProductTerm])
def top_products(limit: int = Query(10, ge=1, le=50)):
    """Return the most frequently mentioned terms in message text."""
    sql = text(
        "SELECT token AS term, COUNT(*) AS mentions "
        "FROM ( "
        "  SELECT lower(regexp_replace(word, '[^a-z0-9]+', '', 'g')) AS token "
        "  FROM fct_messages, regexp_split_to_table(message_text, '\\s+') AS word "
        "  WHERE message_text IS NOT NULL "
        ") terms "
        "WHERE token ~ '^[a-z]+$' "
        "  AND char_length(token) > 3 "
        "  AND token NOT IN (" 
        "    'with','from','your','have','more','than','this','that','will'," 
        "    'just','they','there','their','about','after','which','would'," 
        "    'could','should','what','when','where','while','those','these'," 
        "    'other','posted','price','sale','medical','pharma','pharmacy'," 
        "    'product','products','available','new','order','buy','etb','birr' "
        "  ) "
        "GROUP BY token "
        "ORDER BY mentions DESC "
        "LIMIT :limit"
    )

    try:
        with get_connection() as conn:
            rows = conn.execute(sql, {"limit": limit}).mappings().all()
            return [ProductTerm(term=row["term"], mentions=row["mentions"]) for row in rows]
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/channels/{channel_name}/activity", response_model=ChannelActivityResponse)
def channel_activity(
    channel_name: str,
    days: int = Query(30, ge=1, le=90),
):
    """Return posting activity and trend metrics for a specific channel."""
    summary_sql = text(
        "SELECT "
        "  c.channel_name, "
        "  COUNT(*) AS total_posts, "
        "  SUM(CASE WHEN f.has_image THEN 1 ELSE 0 END) AS messages_with_image, "
        "  ROUND(100.0 * SUM(CASE WHEN f.has_image THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS pct_images, "
        "  ROUND(AVG(f.views)::NUMERIC, 2) AS avg_views, "
        "  ROUND(AVG(f.forwards)::NUMERIC, 2) AS avg_forwards "
        "FROM marts.fct_messages AS f "
        "JOIN marts.dim_channels AS c ON f.channel_key = c.channel_key "
        "WHERE LOWER(c.channel_name) = LOWER(:channel_name) "
        "GROUP BY c.channel_name"
    )

    trend_sql = text(
        "SELECT "
        "  f.message_date::DATE AS date, "
        "  COUNT(*) AS post_count, "
        "  ROUND(AVG(f.views)::NUMERIC, 2) AS avg_views, "
        "  ROUND(AVG(f.forwards)::NUMERIC, 2) AS avg_forwards "
        "FROM marts.fct_messages AS f "
        "JOIN marts.dim_channels AS c ON f.channel_key = c.channel_key "
        "WHERE LOWER(c.channel_name) = LOWER(:channel_name) "
        "GROUP BY f.message_date::DATE "
        "ORDER BY date DESC "
        "LIMIT :days"
    )

    try:
        with get_connection() as conn:
            summary = conn.execute(summary_sql, {"channel_name": channel_name}).mappings().first()
            if summary is None:
                raise HTTPException(status_code=404, detail=f"Channel '{channel_name}' not found")

            trend_rows = conn.execute(trend_sql, {"channel_name": channel_name, "days": days}).mappings().all()

            return ChannelActivityResponse(
                summary=ChannelActivitySummary(
                    channel_name=summary["channel_name"],
                    total_posts=int(summary["total_posts"]),
                    messages_with_image=int(summary["messages_with_image"]),
                    pct_images=float(summary["pct_images"]) if summary["pct_images"] is not None else None,
                    avg_views=float(summary["avg_views"]) if summary["avg_views"] is not None else None,
                    avg_forwards=float(summary["avg_forwards"]) if summary["avg_forwards"] is not None else None,
                ),
                recent_activity=[
                    ChannelTrendRow(
                        date=row["date"],
                        post_count=int(row["post_count"]),
                        avg_views=float(row["avg_views"]) if row["avg_views"] is not None else None,
                        avg_forwards=float(row["avg_forwards"]) if row["avg_forwards"] is not None else None,
                    )
                    for row in trend_rows
                ],
            )
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/search/messages", response_model=list[MessageResult])
def search_messages(
    query: str = Query(..., min_length=2),
    limit: int = Query(20, ge=1, le=100),
):
    """Search for messages containing the given keyword."""
    sql = text(
        "SELECT "
        "  f.message_id, "
        "  c.channel_name, "
        "  f.message_date, "
        "  f.message_text, "
        "  f.has_image, "
        "  f.views, "
        "  f.forwards "
        "FROM marts.fct_messages AS f "
        "JOIN marts.dim_channels AS c ON f.channel_key = c.channel_key "
        "WHERE f.message_text ILIKE :pattern "
        "ORDER BY f.message_date DESC "
        "LIMIT :limit"
    )

    try:
        with get_connection() as conn:
            rows = conn.execute(sql, {"pattern": f"%{query}%", "limit": limit}).mappings().all()
            return [
                MessageResult(
                    message_id=int(row["message_id"]),
                    channel_name=row["channel_name"],
                    message_date=row["message_date"],
                    message_text=row["message_text"],
                    has_image=bool(row["has_image"]),
                    views=int(row["views"]),
                    forwards=int(row["forwards"]),
                )
                for row in rows
            ]
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/reports/visual-content", response_model=VisualContentResponse)
def visual_content_stats():
    """Return visual content statistics for each channel."""
    channel_sql = text(
        "SELECT "
        "  c.channel_name, "
        "  COUNT(*) AS total_messages, "
        "  SUM(CASE WHEN f.has_image THEN 1 ELSE 0 END) AS messages_with_image, "
        "  ROUND(100.0 * SUM(CASE WHEN f.has_image THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS pct_with_image "
        "FROM marts.fct_messages AS f "
        "JOIN marts.dim_channels AS c ON f.channel_key = c.channel_key "
        "GROUP BY c.channel_name "
        "ORDER BY total_messages DESC"
    )

    category_sql = text(
        "SELECT "
        "  image_category, "
        "  COUNT(*) AS count "
        "FROM marts.fct_image_detections "
        "GROUP BY image_category "
        "ORDER BY count DESC"
    )

    try:
        with get_connection() as conn:
            channel_rows = conn.execute(channel_sql).mappings().all()
            categories = None
            if table_exists("fct_image_detections", schema="public"):
                category_rows = conn.execute(category_sql).mappings().all()
                categories = [
                    ImageCategoryBreakdown(image_category=row["image_category"], count=int(row["count"]))
                    for row in category_rows
                ]

            return VisualContentResponse(
                channel_stats=[
                    VisualContentStats(
                        channel_name=row["channel_name"],
                        total_messages=int(row["total_messages"]),
                        messages_with_image=int(row["messages_with_image"]),
                        pct_with_image=float(row["pct_with_image"]) if row["pct_with_image"] is not None else None,
                    )
                    for row in channel_rows
                ],
                category_breakdown=categories,
            )
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=500, detail=str(exc))
