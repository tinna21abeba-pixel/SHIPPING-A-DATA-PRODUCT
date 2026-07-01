"""Pydantic schemas for the analytical API responses."""

from datetime import datetime
from typing import List

from pydantic import BaseModel


class ProductTerm(BaseModel):
    term: str
    mentions: int


class ChannelTrendRow(BaseModel):
    date: datetime
    post_count: int
    avg_views: float | None
    avg_forwards: float | None


class ChannelActivitySummary(BaseModel):
    channel_name: str
    total_posts: int
    messages_with_image: int
    pct_images: float | None
    avg_views: float | None
    avg_forwards: float | None


class ChannelActivityResponse(BaseModel):
    summary: ChannelActivitySummary
    recent_activity: List[ChannelTrendRow]


class MessageResult(BaseModel):
    message_id: int
    channel_name: str
    message_date: datetime
    message_text: str | None
    has_image: bool
    views: int
    forwards: int


class VisualContentStats(BaseModel):
    channel_name: str
    total_messages: int
    messages_with_image: int
    pct_with_image: float | None


class ImageCategoryBreakdown(BaseModel):
    image_category: str
    count: int


class VisualContentResponse(BaseModel):
    channel_stats: List[VisualContentStats]
    category_breakdown: List[ImageCategoryBreakdown] | None = None
