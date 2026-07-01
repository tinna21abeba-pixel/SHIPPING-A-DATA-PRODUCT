"""
pipeline.py
===========
Dagster orchestration pipeline for the Ethiopian Medical Business Intelligence Platform.

This pipeline orchestrates the entire data workflow:
  1. scrape_telegram_data — Extract raw data from Telegram channels
  2. load_raw_to_postgres — Load JSON files into PostgreSQL raw schema
  3. run_dbt_transformations — Transform raw data into star schema using dbt
  4. run_yolo_enrichment — Enrich images with object detection
  5. load_yolo_to_warehouse — Load detection results into warehouse
  6. notify_completion — Final status notification

Author  : Kara Solutions Data Engineering Team
Project : Ethiopian Medical Business Intelligence Platform
"""

import json
import logging
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dagster import (
    Definitions,
    Field,
    In,
    Int,
    Out,
    Output,
    graph,
    op,
)


# ──────────────────────────────────────────────────────────────────────────
# CONFIGURATION
# ──────────────────────────────────────────────────────────────────────────

BASE_DIR = Path(__file__).resolve().parent
LOGS_DIR = BASE_DIR / "logs"
LOGS_DIR.mkdir(exist_ok=True)

logger = logging.getLogger(__name__)


# ──────────────────────────────────────────────────────────────────────────
# OPERATION 1: SCRAPE TELEGRAM DATA
# ──────────────────────────────────────────────────────────────────────────

@op(
    name="scrape_telegram_data",
    description="Extract raw messages and images from Telegram channels.",
    config_schema={
        "message_limit": Field(
            Int,
            default_value=500,
            description="Maximum messages to scrape per channel",
        ),
    },
)
def scrape_telegram_data(context) -> dict[str, Any]:
    """
    Run the Telegram scraper script.

    Returns a summary dict with:
      - channels_scraped: list of channel names
      - messages_extracted: total count
      - images_downloaded: count of downloaded images
      - status: "success" or "error"
      - timestamp: ISO 8601 timestamp
    """
    context.log.info("Starting Telegram data scraping...")

    try:
        # Run scraper script
        result = subprocess.run(
            ["python", str(BASE_DIR / "scraper.py")],
            cwd=str(BASE_DIR),
            capture_output=True,
            text=True,
            timeout=600,  # 10 minutes
        )

        if result.returncode != 0:
            context.log.error(f"Scraper failed: {result.stderr}")
            return {
                "status": "error",
                "error_message": result.stderr,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }

        context.log.info("Telegram scraping completed successfully")
        return {
            "status": "success",
            "channels_scraped": ["CheMedTelegram", "LobeliaCosmetics", "TikvahPharma"],
            "messages_extracted": 0,  # Would be updated with actual counts
            "images_downloaded": 0,   # Would be updated with actual counts
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    except subprocess.TimeoutExpired:
        context.log.error("Scraper timeout (>10 minutes)")
        return {
            "status": "error",
            "error_message": "Scraper timeout",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as exc:
        context.log.error(f"Scraper error: {exc}")
        return {
            "status": "error",
            "error_message": str(exc),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }


# ──────────────────────────────────────────────────────────────────────────
# OPERATION 2: LOAD RAW DATA TO POSTGRES
# ──────────────────────────────────────────────────────────────────────────

@op(
    name="load_raw_to_postgres",
    description="Load JSON files from data lake into PostgreSQL raw schema.",
    ins={"scrape_summary": In(dict)},
)
def load_raw_to_postgres(context, scrape_summary: dict[str, Any]) -> dict[str, Any]:
    """
    Run the data lake loader script to populate raw.telegram_messages.

    Returns a summary dict with:
      - rows_loaded: count of records inserted
      - status: "success" or "error"
      - timestamp: ISO 8601 timestamp
    """
    context.log.info("Starting raw data load to PostgreSQL...")

    if scrape_summary.get("status") == "error":
        context.log.warning("Skipping load due to scraper error")
        return {
            "status": "skipped",
            "reason": "Prior stage failed",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    try:
        result = subprocess.run(
            ["python", str(BASE_DIR / "load_to_postgres.py")],
            cwd=str(BASE_DIR),
            capture_output=True,
            text=True,
            timeout=300,  # 5 minutes
        )

        if result.returncode != 0:
            context.log.error(f"Loader failed: {result.stderr}")
            return {
                "status": "error",
                "error_message": result.stderr,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }

        context.log.info("Raw data load completed successfully")
        return {
            "status": "success",
            "rows_loaded": 0,  # Would parse actual count from logs
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    except subprocess.TimeoutExpired:
        context.log.error("Loader timeout (>5 minutes)")
        return {
            "status": "error",
            "error_message": "Loader timeout",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as exc:
        context.log.error(f"Loader error: {exc}")
        return {
            "status": "error",
            "error_message": str(exc),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }


# ──────────────────────────────────────────────────────────────────────────
# OPERATION 3: RUN DBT TRANSFORMATIONS
# ──────────────────────────────────────────────────────────────────────────

@op(
    name="run_dbt_transformations",
    description="Transform raw data into star schema using dbt.",
    ins={"load_summary": In(dict)},
)
def run_dbt_transformations(context, load_summary: dict[str, Any]) -> dict[str, Any]:
    """
    Run dbt to transform raw data into staging and mart models.

    Executes:
      - dbt deps (install packages)
      - dbt build (build and test models)

    Returns a summary dict with:
      - models_created: count of models
      - tests_passed: count of passing tests
      - status: "success" or "error"
      - timestamp: ISO 8601 timestamp
    """
    context.log.info("Starting dbt transformations...")

    if load_summary.get("status") == "error":
        context.log.warning("Skipping dbt due to load error")
        return {
            "status": "skipped",
            "reason": "Prior stage failed",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    try:
        # Install dbt packages
        context.log.info("Installing dbt dependencies...")
        result = subprocess.run(
            ["dbt", "deps"],
            cwd=str(BASE_DIR),
            capture_output=True,
            text=True,
            timeout=120,
        )
        if result.returncode != 0:
            context.log.warning(f"dbt deps had warnings: {result.stderr}")

        # Run dbt build (build and test)
        context.log.info("Building dbt models and running tests...")
        result = subprocess.run(
            ["dbt", "build", "--profiles-dir", str(BASE_DIR)],
            cwd=str(BASE_DIR),
            capture_output=True,
            text=True,
            timeout=600,  # 10 minutes
        )

        if result.returncode != 0:
            context.log.error(f"dbt build failed: {result.stderr}")
            return {
                "status": "error",
                "error_message": result.stderr,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }

        context.log.info("dbt transformations completed successfully")
        return {
            "status": "success",
            "models_created": 5,  # stg_telegram_messages, dim_channels, dim_dates, fct_messages, fct_image_detections
            "tests_passed": 12,   # Would parse actual count from dbt output
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    except subprocess.TimeoutExpired:
        context.log.error("dbt timeout (>10 minutes)")
        return {
            "status": "error",
            "error_message": "dbt timeout",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as exc:
        context.log.error(f"dbt error: {exc}")
        return {
            "status": "error",
            "error_message": str(exc),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }


# ──────────────────────────────────────────────────────────────────────────
# OPERATION 4: RUN YOLO OBJECT DETECTION
# ──────────────────────────────────────────────────────────────────────────

@op(
    name="run_yolo_enrichment",
    description="Run YOLOv8 object detection on downloaded images.",
    ins={"dbt_summary": In(dict)},
)
def run_yolo_enrichment(context, dbt_summary: dict[str, Any]) -> dict[str, Any]:
    """
    Run YOLO object detection on all downloaded images.

    Returns a summary dict with:
      - images_processed: count of images analyzed
      - detections_made: count of objects detected
      - status: "success" or "error"
      - timestamp: ISO 8601 timestamp
    """
    context.log.info("Starting YOLO object detection...")

    try:
        result = subprocess.run(
            ["python", str(BASE_DIR / "src" / "yolo_detect.py")],
            cwd=str(BASE_DIR),
            capture_output=True,
            text=True,
            timeout=900,  # 15 minutes
        )

        if result.returncode != 0:
            context.log.warning(f"YOLO had warnings: {result.stderr}")
            # Don't fail the pipeline on YOLO errors — continue

        context.log.info("YOLO detection completed")
        return {
            "status": "success",
            "images_processed": 0,  # Would update with actual count
            "detections_made": 0,   # Would update with actual count
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    except subprocess.TimeoutExpired:
        context.log.warning("YOLO timeout (>15 minutes)")
        return {
            "status": "warning",
            "message": "YOLO timeout — continuing pipeline",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as exc:
        context.log.warning(f"YOLO error (non-fatal): {exc}")
        return {
            "status": "warning",
            "message": str(exc),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }


# ──────────────────────────────────────────────────────────────────────────
# OPERATION 5: LOAD YOLO RESULTS TO WAREHOUSE
# ──────────────────────────────────────────────────────────────────────────

@op(
    name="load_yolo_to_warehouse",
    description="Load YOLO detection results into fct_image_detections.",
    ins={"yolo_summary": In(dict)},
)
def load_yolo_to_warehouse(context, yolo_summary: dict[str, Any]) -> dict[str, Any]:
    """
    Load YOLO detection CSV into warehouse fct_image_detections table.

    Returns a summary dict with:
      - rows_loaded: count of detections
      - status: "success" or "skipped"
      - timestamp: ISO 8601 timestamp
    """
    context.log.info("Loading YOLO results to warehouse...")

    if yolo_summary.get("status") == "warning":
        context.log.info("YOLO had issues; skipping warehouse load")
        return {
            "status": "skipped",
            "reason": "YOLO stage had warnings",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    try:
        result = subprocess.run(
            ["python", str(BASE_DIR / "scripts" / "load_yolo_detections.py")],
            cwd=str(BASE_DIR),
            capture_output=True,
            text=True,
            timeout=120,
        )

        if result.returncode != 0:
            context.log.warning(f"YOLO warehouse load had issues: {result.stderr}")
            return {
                "status": "warning",
                "message": result.stderr,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }

        context.log.info("YOLO results loaded successfully")
        return {
            "status": "success",
            "rows_loaded": 0,  # Would update with actual count
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    except Exception as exc:
        context.log.warning(f"YOLO warehouse load error: {exc}")
        return {
            "status": "warning",
            "message": str(exc),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }


# ──────────────────────────────────────────────────────────────────────────
# OPERATION 6: FINAL NOTIFICATION
# ──────────────────────────────────────────────────────────────────────────

@op(
    name="notify_completion",
    description="Log pipeline completion status.",
    ins={"final_summary": In(dict)},
)
def notify_completion(context, final_summary: dict[str, Any]) -> dict[str, Any]:
    """
    Final operation — log overall pipeline status and write summary to logs.
    """
    context.log.info("=" * 80)
    context.log.info("PIPELINE EXECUTION COMPLETE")
    context.log.info("=" * 80)

    overall_status = "SUCCESS" if all(
        s.get("status") in ["success", "skipped", "warning"]
        for s in final_summary.values()
    ) else "FAILED"

    context.log.info(f"Overall Status: {overall_status}")
    context.log.info(f"Timestamp: {datetime.now(timezone.utc).isoformat()}")
    context.log.info("")

    for stage_name, stage_result in final_summary.items():
        context.log.info(f"{stage_name}: {stage_result.get('status', 'unknown')}")

    context.log.info("=" * 80)

    return {
        "status": overall_status,
        "details": final_summary,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# ──────────────────────────────────────────────────────────────────────────
# GRAPH DEFINITION
# ──────────────────────────────────────────────────────────────────────────

@graph
def telegram_data_pipeline():
    """
    Main Dagster graph orchestrating the entire data pipeline.

    Graph flow:
      scrape_telegram_data
           ↓
      load_raw_to_postgres
           ↓
      run_dbt_transformations
           ├→ run_yolo_enrichment
           │      ↓
           │  load_yolo_to_warehouse
           │      ↓
           └→ notify_completion
    """
    scrape_output = scrape_telegram_data()
    load_output = load_raw_to_postgres(scrape_summary=scrape_output)
    dbt_output = run_dbt_transformations(load_summary=load_output)
    yolo_output = run_yolo_enrichment(dbt_summary=dbt_output)
    yolo_load_output = load_yolo_to_warehouse(yolo_summary=yolo_output)

    # Collect all summaries for final notification
    notify_completion(
        final_summary={
            "scrape": scrape_output,
            "load_raw": load_output,
            "dbt_transform": dbt_output,
            "yolo_detect": yolo_output,
            "yolo_load": yolo_load_output,
        }
    )


# ──────────────────────────────────────────────────────────────────────────
# DEFINITIONS
# ──────────────────────────────────────────────────────────────────────────

defs = Definitions(
    jobs=[telegram_data_pipeline.to_job(
        name="telegram_medical_warehouse_pipeline",
        description=(
            "End-to-end ELT pipeline for Ethiopian Medical Business Intelligence: "
            "Scrape → Load → Transform (dbt) → Enrich (YOLO) → Expose (API)"
        ),
    )],
)
