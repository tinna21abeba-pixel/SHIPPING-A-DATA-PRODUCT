"""
scripts/load_to_postgres.py
============================
Reads partitioned JSON files from the raw data lake and performs a bulk
upsert into the `raw.telegram_messages` table in PostgreSQL.

Design principles:
  - Idempotent: re-running the script never creates duplicates (ON CONFLICT DO UPDATE).
  - Schema-first: the raw schema and table are created if they do not exist.
  - Bulk-efficient: records are inserted in batches using execute_values for
    performance (avoids per-row round-trips).
  - Observable: rich logging at every stage of the ETL micro-pipeline.

Author  : Kara Solutions Data Engineering Team
Project : Ethiopian Medical Business Intelligence Platform
"""

import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Load environment variables
# ---------------------------------------------------------------------------
load_dotenv()

# ---------------------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_LAKE_ROOT = BASE_DIR / "data" / "raw" / "telegram_messages"
LOG_DIR = BASE_DIR / "logs"

# Batch size for bulk inserts — tune based on available memory
INSERT_BATCH_SIZE = 500

# PostgreSQL connection parameters — read from environment
DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "medical_warehouse"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", ""),
}

# ---------------------------------------------------------------------------
# LOGGING
# ---------------------------------------------------------------------------

def setup_logging() -> logging.Logger:
    """Configure file + console logger for the loader process."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_file = LOG_DIR / f"loader_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logger = logging.getLogger("pg_loader")
    logger.setLevel(logging.DEBUG)

    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(ch)
    logger.info("Loader logger initialised → %s", log_file)
    return logger


logger = setup_logging()


# ---------------------------------------------------------------------------
# SCHEMA & TABLE DDL
# ---------------------------------------------------------------------------

DDL_CREATE_SCHEMA = "CREATE SCHEMA IF NOT EXISTS raw;"

DDL_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS raw.telegram_messages (
    -- Composite natural primary key: a message_id is unique per channel
    message_id      BIGINT          NOT NULL,
    channel_name    TEXT            NOT NULL,

    -- Temporal
    message_date    TIMESTAMPTZ,

    -- Content
    message_text    TEXT,
    has_media       BOOLEAN         DEFAULT FALSE,
    image_path      TEXT,

    -- Engagement metrics (nullable — not all messages expose these)
    views           INTEGER,
    forwards        INTEGER,

    -- Audit fields managed by the loader
    loaded_at       TIMESTAMPTZ     DEFAULT NOW(),

    -- Enforce uniqueness on the natural key
    CONSTRAINT pk_telegram_messages PRIMARY KEY (message_id, channel_name)
);
"""

DDL_CREATE_INDEX = """
CREATE INDEX IF NOT EXISTS idx_telegram_messages_channel
    ON raw.telegram_messages (channel_name);

CREATE INDEX IF NOT EXISTS idx_telegram_messages_date
    ON raw.telegram_messages (message_date);
"""


# ---------------------------------------------------------------------------
# DATABASE HELPERS
# ---------------------------------------------------------------------------

def get_connection() -> psycopg2.extensions.connection:
    """
    Create and return a psycopg2 database connection using the configured
    DB_CONFIG dictionary.

    Returns
    -------
    psycopg2.extensions.connection
        Open database connection.

    Raises
    ------
    SystemExit
        If the connection cannot be established (misconfigured credentials,
        unreachable host, etc.).
    """
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        logger.info(
            "Connected to PostgreSQL at %s:%s/%s",
            DB_CONFIG["host"],
            DB_CONFIG["port"],
            DB_CONFIG["dbname"],
        )
        return conn
    except psycopg2.OperationalError as exc:
        logger.critical("Failed to connect to PostgreSQL: %s", exc)
        sys.exit(1)


def ensure_schema_and_table(conn: psycopg2.extensions.connection) -> None:
    """
    Idempotently create the `raw` schema and `raw.telegram_messages` table
    along with supporting indexes if they do not already exist.

    Parameters
    ----------
    conn : psycopg2.extensions.connection
        Open database connection.
    """
    with conn.cursor() as cur:
        logger.info("Ensuring raw schema exists…")
        cur.execute(DDL_CREATE_SCHEMA)

        logger.info("Ensuring raw.telegram_messages table exists…")
        cur.execute(DDL_CREATE_TABLE)

        logger.info("Ensuring indexes exist…")
        cur.execute(DDL_CREATE_INDEX)

    conn.commit()
    logger.info("Schema, table, and indexes verified.")


# ---------------------------------------------------------------------------
# DATA LAKE READER
# ---------------------------------------------------------------------------

def discover_json_files() -> list[Path]:
    """
    Walk the partitioned data lake directory and collect all JSON files.

    Expected structure:
        data/raw/telegram_messages/YYYY-MM-DD/<channel_name>.json

    Returns
    -------
    list[Path]
        Sorted list of all JSON file paths discovered in the lake.
    """
    if not DATA_LAKE_ROOT.exists():
        logger.warning(
            "Data lake root does not exist: %s — nothing to load.",
            DATA_LAKE_ROOT,
        )
        return []

    files = sorted(DATA_LAKE_ROOT.rglob("*.json"))
    logger.info("Discovered %d JSON file(s) in the data lake.", len(files))
    return files


def read_records_from_file(json_path: Path) -> list[dict]:
    """
    Parse a single JSON partition file and return its records.

    Parameters
    ----------
    json_path : Path
        Path to a JSON file containing a list of message records.

    Returns
    -------
    list[dict]
        Parsed list of message dictionaries (may be empty).
    """
    try:
        with open(json_path, "r", encoding="utf-8") as fh:
            data = json.load(fh)

        if not isinstance(data, list):
            logger.warning("Unexpected format in %s — skipping.", json_path)
            return []

        logger.debug("Read %d records from %s", len(data), json_path)
        return data

    except (json.JSONDecodeError, OSError) as exc:
        logger.error("Failed to read %s: %s", json_path, exc)
        return []


# ---------------------------------------------------------------------------
# RECORD NORMALISER
# ---------------------------------------------------------------------------

def normalise_record(raw: dict) -> tuple | None:
    """
    Validate and coerce a raw dictionary into a typed tuple matching the
    column order of the INSERT statement.

    Column order:
        (message_id, channel_name, message_date, message_text,
         has_media, image_path, views, forwards)

    Parameters
    ----------
    raw : dict
        A single message record as loaded from the JSON lake.

    Returns
    -------
    tuple or None
        Typed tuple ready for bulk insert, or None if the record is invalid
        and should be skipped.
    """
    # ── Required fields ───────────────────────────────────────────────────
    message_id = raw.get("message_id")
    channel_name = raw.get("channel_name")

    if message_id is None or channel_name is None:
        logger.debug("Skipping record missing message_id or channel_name: %s", raw)
        return None

    try:
        message_id = int(message_id)
    except (TypeError, ValueError):
        logger.debug("Invalid message_id '%s', skipping.", message_id)
        return None

    # ── Temporal field — parse ISO-8601 string to datetime ────────────────
    message_date_raw = raw.get("message_date")
    message_date: datetime | None = None
    if message_date_raw:
        try:
            message_date = datetime.fromisoformat(str(message_date_raw))
            # Ensure timezone-aware (coerce naïve datetimes to UTC)
            if message_date.tzinfo is None:
                message_date = message_date.replace(tzinfo=timezone.utc)
        except ValueError:
            logger.debug("Unparseable message_date '%s', storing as NULL.", message_date_raw)

    # ── Optional fields ───────────────────────────────────────────────────
    message_text: str | None = raw.get("message_text") or None
    has_media: bool = bool(raw.get("has_media", False))
    image_path: str | None = raw.get("image_path") or None

    views_raw = raw.get("views")
    views: int | None = int(views_raw) if views_raw is not None else None

    forwards_raw = raw.get("forwards")
    forwards: int | None = int(forwards_raw) if forwards_raw is not None else None

    return (
        message_id,
        str(channel_name),
        message_date,
        message_text,
        has_media,
        image_path,
        views,
        forwards,
    )


# ---------------------------------------------------------------------------
# BULK UPSERT
# ---------------------------------------------------------------------------

UPSERT_SQL = """
INSERT INTO raw.telegram_messages (
    message_id, channel_name, message_date, message_text,
    has_media, image_path, views, forwards
)
VALUES %s
ON CONFLICT (message_id, channel_name)
DO UPDATE SET
    message_date  = EXCLUDED.message_date,
    message_text  = EXCLUDED.message_text,
    has_media     = EXCLUDED.has_media,
    image_path    = COALESCE(EXCLUDED.image_path, raw.telegram_messages.image_path),
    views         = EXCLUDED.views,
    forwards      = EXCLUDED.forwards,
    loaded_at     = NOW();
"""


def bulk_upsert(
    conn: psycopg2.extensions.connection,
    records: list[tuple],
) -> int:
    """
    Perform a batched upsert of normalised record tuples into PostgreSQL.

    Uses `psycopg2.extras.execute_values` which builds a single multi-row
    VALUES clause per batch — significantly more performant than per-row
    execute() calls.

    Parameters
    ----------
    conn : psycopg2.extensions.connection
        Open database connection.
    records : list[tuple]
        Normalised tuples to insert (already validated by normalise_record).

    Returns
    -------
    int
        Total number of rows upserted across all batches.
    """
    total_upserted = 0

    for batch_start in range(0, len(records), INSERT_BATCH_SIZE):
        batch = records[batch_start : batch_start + INSERT_BATCH_SIZE]

        try:
            with conn.cursor() as cur:
                psycopg2.extras.execute_values(
                    cur,
                    UPSERT_SQL,
                    batch,
                    template=None,
                    page_size=INSERT_BATCH_SIZE,
                )
            conn.commit()
            total_upserted += len(batch)
            logger.debug("Upserted batch of %d records.", len(batch))

        except psycopg2.Error as exc:
            conn.rollback()
            logger.error(
                "Batch upsert failed (rows %d–%d): %s",
                batch_start,
                batch_start + len(batch),
                exc,
            )

    return total_upserted


# ---------------------------------------------------------------------------
# MAIN ORCHESTRATOR
# ---------------------------------------------------------------------------

def main() -> None:
    """
    Entry point: connects to PostgreSQL, prepares the schema, walks the data
    lake, normalises records, and performs bulk upsert for each JSON file.
    """
    logger.info("═══ Starting PostgreSQL data loader ═══")
    start_time = datetime.now(timezone.utc)

    # ── 1. Connect and bootstrap schema ───────────────────────────────────
    conn = get_connection()
    ensure_schema_and_table(conn)

    # ── 2. Discover all JSON partition files in the data lake ─────────────
    json_files = discover_json_files()
    if not json_files:
        logger.warning("No JSON files found. Exiting without loading.")
        conn.close()
        return

    # ── 3. Process each file ──────────────────────────────────────────────
    grand_total_loaded = 0
    grand_total_skipped = 0

    for json_path in json_files:
        logger.info("Processing: %s", json_path.relative_to(BASE_DIR))
        raw_records = read_records_from_file(json_path)

        if not raw_records:
            continue

        # Normalise and filter out invalid records
        normalised: list[tuple] = []
        skipped = 0
        for raw in raw_records:
            result = normalise_record(raw)
            if result is not None:
                normalised.append(result)
            else:
                skipped += 1

        if skipped > 0:
            logger.warning(
                "  Skipped %d invalid records in %s.",
                skipped,
                json_path.name,
            )
            grand_total_skipped += skipped

        # Bulk upsert valid records
        if normalised:
            n_upserted = bulk_upsert(conn, normalised)
            grand_total_loaded += n_upserted
            logger.info(
                "  Upserted %d / %d valid records from %s.",
                n_upserted,
                len(normalised),
                json_path.name,
            )

    # ── 4. Summary ────────────────────────────────────────────────────────
    elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()
    conn.close()

    logger.info(
        "═══ Loader complete in %.1fs | Loaded: %d | Skipped: %d ═══",
        elapsed,
        grand_total_loaded,
        grand_total_skipped,
    )


# ---------------------------------------------------------------------------
# ENTRYPOINT
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    main()
