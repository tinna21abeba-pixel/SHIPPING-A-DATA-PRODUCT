"""
scripts/load_yolo_detections.py
===============================
Load YOLO detection results from the processed CSV into PostgreSQL.
This creates a raw.yolo_detections table and performs an idempotent bulk upsert.
"""

import csv
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------------------

load_dotenv()
BASE_DIR = Path(__file__).resolve().parent.parent
CSV_PATH = BASE_DIR / "data" / "processed" / "yolo_detections.csv"
LOG_DIR = BASE_DIR / "logs"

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
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_file = LOG_DIR / f"load_yolo_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logger = logging.getLogger("load_yolo")
    logger.setLevel(logging.DEBUG)

    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger


logger = setup_logging()


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------

DDL_CREATE_SCHEMA = "CREATE SCHEMA IF NOT EXISTS raw;"

DDL_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS raw.yolo_detections (
    image_path TEXT NOT NULL,
    channel_name TEXT NOT NULL,
    message_id BIGINT NOT NULL,
    detected_class TEXT NOT NULL,
    confidence_score NUMERIC NOT NULL,
    image_category TEXT NOT NULL,
    loaded_at TIMESTAMPTZ DEFAULT NOW()
);
"""

DDL_CREATE_INDEX = """
CREATE UNIQUE INDEX IF NOT EXISTS uq_yolo_detections
    ON raw.yolo_detections (image_path, detected_class, confidence_score);
"""

# ---------------------------------------------------------------------------
# DATABASE HELPERS
# ---------------------------------------------------------------------------


def get_connection() -> psycopg2.extensions.connection:
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        conn.autocommit = False
        return conn
    except psycopg2.OperationalError as exc:
        logger.error("Unable to connect to PostgreSQL: %s", exc)
        sys.exit(1)


def ensure_schema_and_table(conn: psycopg2.extensions.connection) -> None:
    with conn.cursor() as cur:
        logger.info("Ensuring raw schema and yolo_detections table exist.")
        cur.execute(DDL_CREATE_SCHEMA)
        cur.execute(DDL_CREATE_TABLE)
        cur.execute(DDL_CREATE_INDEX)
    conn.commit()


def read_csv_rows() -> list[tuple]:
    if not CSV_PATH.exists():
        logger.error("YOLO detection CSV not found: %s", CSV_PATH)
        sys.exit(1)

    rows: list[tuple] = []
    with open(CSV_PATH, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for record in reader:
            try:
                rows.append(
                    (
                        record["image_path"],
                        record["channel_name"],
                        int(record["message_id"]),
                        record["detected_class"],
                        float(record["confidence_score"]),
                        record["image_category"],
                    )
                )
            except Exception as exc:
                logger.warning("Skipping malformed row: %s | %s", record, exc)
    logger.info("Loaded %d valid rows from %s", len(rows), CSV_PATH)
    return rows


def load_rows(conn: psycopg2.extensions.connection, rows: list[tuple]) -> None:
    insert_sql = """
    INSERT INTO raw.yolo_detections (
        image_path, channel_name, message_id,
        detected_class, confidence_score, image_category
    ) VALUES %s
    ON CONFLICT DO NOTHING
    """

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            insert_sql,
            rows,
            template=None,
            page_size=500,
        )


def main() -> None:
    logger.info("=== Loading YOLO detections into PostgreSQL ===")
    rows = read_csv_rows()
    if not rows:
        logger.warning("No rows to load. Exiting.")
        return

    conn = get_connection()
    try:
        ensure_schema_and_table(conn)
        load_rows(conn, rows)
        conn.commit()
        logger.info("Loaded %d rows into raw.yolo_detections.", len(rows))
    except Exception as exc:
        logger.exception("Failed to load YOLO detections: %s", exc)
        conn.rollback()
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
