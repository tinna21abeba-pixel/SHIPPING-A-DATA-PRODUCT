"""
src/scraper.py
==============
Production-grade Telegram scraper for Ethiopian medical business intelligence.
Extracts messages and images from public Telegram channels and stores them
in a partitioned data lake structure.

Author  : Kara Solutions Data Engineering Team
Project : Ethiopian Medical Business Intelligence Platform
"""

import asyncio
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from telethon import TelegramClient, errors
from telethon.tl.types import MessageMediaPhoto

# ---------------------------------------------------------------------------
# Load environment variables from .env file
# ---------------------------------------------------------------------------
load_dotenv()

# ---------------------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------------------

# Telegram channels to scrape (public usernames)
TARGET_CHANNELS: list[str] = [
    "@CheMedTelegram",
    "@LobeliaCosmetics",
    "@TikvahPharma",
]

# Maximum messages to fetch per channel (set None for unlimited)
MESSAGE_LIMIT: int | None = 500

# Base paths — all relative to the repository root
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_LAKE_ROOT = BASE_DIR / "data" / "raw" / "telegram_messages"
IMAGE_ROOT = BASE_DIR / "data" / "raw" / "images"
LOG_DIR = BASE_DIR / "logs"

# Telegram API credentials — loaded from environment
API_ID: int = int(os.getenv("TELEGRAM_API_ID", "0"))
API_HASH: str = os.getenv("TELEGRAM_API_HASH", "")
SESSION_NAME: str = os.getenv("TELEGRAM_SESSION_NAME", "kara_scraper")


# ---------------------------------------------------------------------------
# LOGGING SETUP
# ---------------------------------------------------------------------------

def setup_logging() -> logging.Logger:
    """
    Configure a dual-sink logger that writes to both stdout and a
    date-stamped log file under the logs/ directory.

    Returns
    -------
    logging.Logger
        Configured application logger.
    """
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    log_filename = LOG_DIR / f"scraper_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    log_format = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    logger = logging.getLogger("telegram_scraper")
    logger.setLevel(logging.DEBUG)

    # --- File handler (DEBUG and above) ---
    file_handler = logging.FileHandler(log_filename, encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(log_format)

    # --- Console handler (INFO and above) ---
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(log_format)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    logger.info("Logger initialised. Writing logs to: %s", log_filename)
    return logger


logger = setup_logging()


# ---------------------------------------------------------------------------
# HELPER UTILITIES
# ---------------------------------------------------------------------------

def sanitise_channel_name(channel: str) -> str:
    """
    Strip the leading '@' from a channel handle to use as a safe
    directory/file name component.

    Parameters
    ----------
    channel : str
        Raw channel handle, e.g. '@CheMedTelegram'.

    Returns
    -------
    str
        Clean name, e.g. 'CheMedTelegram'.
    """
    return channel.lstrip("@")


def get_partition_path(date: datetime, channel_name: str) -> Path:
    """
    Build the partitioned data lake path for a given date and channel.

    Directory layout:
        data/raw/telegram_messages/YYYY-MM-DD/<channel_name>.json

    Parameters
    ----------
    date : datetime
        The UTC date of the message batch.
    channel_name : str
        Clean channel name (no '@').

    Returns
    -------
    Path
        Full path to the target JSON file.
    """
    date_partition = date.strftime("%Y-%m-%d")
    partition_dir = DATA_LAKE_ROOT / date_partition
    partition_dir.mkdir(parents=True, exist_ok=True)
    return partition_dir / f"{channel_name}.json"


def get_image_path(channel_name: str, message_id: int) -> Path:
    """
    Build the structured image storage path for a given message.

    Directory layout:
        data/raw/images/<channel_name>/<message_id>.jpg

    Parameters
    ----------
    channel_name : str
        Clean channel name (no '@').
    message_id : int
        Unique message identifier from Telegram.

    Returns
    -------
    Path
        Full path where the image will be saved.
    """
    image_dir = IMAGE_ROOT / channel_name
    image_dir.mkdir(parents=True, exist_ok=True)
    return image_dir / f"{message_id}.jpg"


# ---------------------------------------------------------------------------
# IMAGE DOWNLOADER
# ---------------------------------------------------------------------------

async def download_image(
    client: TelegramClient,
    message: Any,
    channel_name: str,
) -> str | None:
    """
    Download the photo attached to a Telegram message and return its path.

    Parameters
    ----------
    client : TelegramClient
        Authenticated Telethon client instance.
    message : telethon.tl.types.Message
        The Telegram message object containing media.
    channel_name : str
        Clean channel name used to determine the storage sub-directory.

    Returns
    -------
    str or None
        Relative path to the downloaded image (POSIX string), or None on
        failure.
    """
    image_path = get_image_path(channel_name, message.id)

    # Skip download if image already exists (idempotent re-runs)
    if image_path.exists():
        logger.debug("Image already exists, skipping: %s", image_path)
        return str(image_path.relative_to(BASE_DIR))

    try:
        await client.download_media(message.media, file=str(image_path))
        logger.debug("Downloaded image: %s", image_path)
        return str(image_path.relative_to(BASE_DIR))

    except errors.FloodWaitError as exc:
        # Telegram rate-limit — wait the required number of seconds
        logger.warning(
            "Rate limit hit while downloading image for msg %d. "
            "Sleeping %d seconds.",
            message.id,
            exc.seconds,
        )
        await asyncio.sleep(exc.seconds)
        return None

    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Failed to download image for msg %d in channel '%s': %s",
            message.id,
            channel_name,
            exc,
        )
        return None


# ---------------------------------------------------------------------------
# PER-CHANNEL SCRAPER
# ---------------------------------------------------------------------------

async def scrape_channel(
    client: TelegramClient,
    channel_handle: str,
) -> None:
    """
    Scrape all target messages from a single Telegram channel and persist
    them to the data lake as partitioned JSON files.

    Each message is serialised to a flat dictionary matching the
    raw.telegram_messages schema:

        message_id   : int
        channel_name : str
        message_date : str  (ISO-8601 UTC)
        message_text : str | None
        has_media    : bool
        image_path   : str | None
        views        : int | None
        forwards     : int | None

    Messages are grouped by their UTC date before being written so that
    each JSON file contains only messages from a single calendar day,
    preserving the partitioned lake structure.

    Parameters
    ----------
    client : TelegramClient
        Authenticated Telethon client instance.
    channel_handle : str
        Public channel handle, e.g. '@CheMedTelegram'.
    """
    channel_name = sanitise_channel_name(channel_handle)
    logger.info("━━━ Starting scrape for channel: %s ━━━", channel_handle)

    # Group messages by UTC date  →  { "YYYY-MM-DD": [message_dict, ...] }
    messages_by_date: dict[str, list[dict]] = {}
    total_scraped = 0
    total_images = 0

    try:
        # Resolve the channel entity once — avoids repeated API look-ups
        entity = await client.get_entity(channel_handle)

        async for message in client.iter_messages(entity, limit=MESSAGE_LIMIT):
            # ── Determine if message carries a photo ──────────────────────
            has_media = isinstance(message.media, MessageMediaPhoto)

            # ── Download image if present ─────────────────────────────────
            image_path: str | None = None
            if has_media:
                image_path = await download_image(client, message, channel_name)
                if image_path:
                    total_images += 1

            # ── Normalise message date to UTC ISO-8601 string ─────────────
            msg_date: datetime = message.date
            if msg_date.tzinfo is None:
                # Telethon always returns UTC-aware datetimes, but guard anyway
                msg_date = msg_date.replace(tzinfo=timezone.utc)
            date_str = msg_date.strftime("%Y-%m-%d")
            date_iso = msg_date.isoformat()

            # ── Build the flat record ─────────────────────────────────────
            record: dict[str, Any] = {
                "message_id": message.id,
                "channel_name": channel_name,
                "message_date": date_iso,
                "message_text": message.text or None,
                "has_media": has_media,
                "image_path": image_path,
                "views": message.views,
                "forwards": message.forwards,
            }

            # ── Partition by date ─────────────────────────────────────────
            messages_by_date.setdefault(date_str, []).append(record)
            total_scraped += 1

            # Log progress every 100 messages
            if total_scraped % 100 == 0:
                logger.info(
                    "  [%s] Scraped %d messages so far…",
                    channel_name,
                    total_scraped,
                )

    except errors.FloodWaitError as exc:
        logger.warning(
            "Rate limit hit for channel '%s'. Sleeping %d seconds before continuing.",
            channel_handle,
            exc.seconds,
        )
        await asyncio.sleep(exc.seconds)

    except errors.ChannelPrivateError:
        logger.error(
            "Channel '%s' is private or access was denied. Skipping.",
            channel_handle,
        )
        return

    except errors.UsernameNotOccupiedError:
        logger.error(
            "Channel handle '%s' does not exist. Check the username and retry.",
            channel_handle,
        )
        return

    except Exception as exc:  # noqa: BLE001
        logger.exception(
            "Unexpected error while scraping channel '%s': %s",
            channel_handle,
            exc,
        )
        return

    # ── Persist partitioned JSON files ────────────────────────────────────
    for date_str, records in messages_by_date.items():
        # Reconstruct a date object for the helper function
        partition_date = datetime.strptime(date_str, "%Y-%m-%d").replace(
            tzinfo=timezone.utc
        )
        output_path = get_partition_path(partition_date, channel_name)

        # Merge with any existing data for the same partition (idempotent)
        existing_records: list[dict] = []
        if output_path.exists():
            try:
                with open(output_path, "r", encoding="utf-8") as fh:
                    existing_records = json.load(fh)
                logger.debug(
                    "Found %d existing records in %s — merging.",
                    len(existing_records),
                    output_path,
                )
            except (json.JSONDecodeError, OSError) as exc:
                logger.warning(
                    "Could not read existing file %s (%s). Overwriting.",
                    output_path,
                    exc,
                )

        # Deduplicate on message_id before writing
        existing_ids = {r["message_id"] for r in existing_records}
        new_records = [r for r in records if r["message_id"] not in existing_ids]
        merged = existing_records + new_records

        with open(output_path, "w", encoding="utf-8") as fh:
            json.dump(merged, fh, ensure_ascii=False, indent=2, default=str)

        logger.info(
            "  [%s] Wrote %d new records (%d total) → %s",
            channel_name,
            len(new_records),
            len(merged),
            output_path.relative_to(BASE_DIR),
        )

    logger.info(
        "━━━ Finished channel: %s | Messages: %d | Images: %d ━━━",
        channel_handle,
        total_scraped,
        total_images,
    )


# ---------------------------------------------------------------------------
# MAIN ORCHESTRATOR
# ---------------------------------------------------------------------------

async def main() -> None:
    """
    Entry point: validates credentials, initialises the Telethon client,
    and runs the scraper sequentially across all target channels.
    """
    # ── Pre-flight credential check ───────────────────────────────────────
    if API_ID == 0 or not API_HASH:
        logger.critical(
            "TELEGRAM_API_ID or TELEGRAM_API_HASH not set in .env. "
            "Register at https://my.telegram.org and add credentials."
        )
        sys.exit(1)

    logger.info("Initialising Telegram client (session: %s)…", SESSION_NAME)

    # ── Build client and connect ──────────────────────────────────────────
    client = TelegramClient(
        SESSION_NAME,
        API_ID,
        API_HASH,
        system_version="4.16.30-vxCUSTOM",   # prevents version-ban edge cases
    )

    async with client:
        logger.info("Connected to Telegram. Starting channel scrape loop.")
        start_time = datetime.now(timezone.utc)

        for channel in TARGET_CHANNELS:
            await scrape_channel(client, channel)

        elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()
        logger.info(
            "All channels processed in %.1f seconds. Pipeline complete.",
            elapsed,
        )


# ---------------------------------------------------------------------------
# ENTRYPOINT
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    asyncio.run(main())
