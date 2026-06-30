"""
src/yolo_detect.py
===================
YOLOv8-based object detection and image classification for the Ethiopian
Medical Business Intelligence Platform.

Scans images downloaded in Task 1, runs YOLOv8n object detection on each,
classifies images into business-relevant categories, and writes results to
a CSV file for downstream loading into the data warehouse
(Task 3 -> fct_image_detections).

Author  : Kara Solutions Data Engineering Team
Project : Ethiopian Medical Business Intelligence Platform
"""

import csv
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ultralytics import YOLO

# ---------------------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent.parent
IMAGE_ROOT = BASE_DIR / "data" / "raw" / "images"
OUTPUT_DIR = BASE_DIR / "data" / "processed"
OUTPUT_CSV = OUTPUT_DIR / "yolo_detections.csv"
LOG_DIR = BASE_DIR / "logs"

MODEL_NAME = "yolov8n.pt"
CONFIDENCE_THRESHOLD = 0.35  # ignore low-confidence noise detections

# COCO classes treated as a "person" signal
PERSON_CLASSES: set[str] = {"person"}

# COCO classes treated as a "product / container" signal.
# LIMITATION: YOLOv8n is trained on the 80-class COCO dataset, which has no
# domain-specific classes like "pill bottle", "cream jar", or "blister pack".
# We approximate medical/cosmetic packaging using the closest available COCO
# container-like classes. This is a known limitation to discuss in the report
# (see Task 3 "Analyze Results" -> limitations of pre-trained models).
PRODUCT_CLASSES: set[str] = {"bottle", "cup", "wine glass", "vase"}

VALID_IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png"}


# ---------------------------------------------------------------------------
# LOGGING SETUP
# ---------------------------------------------------------------------------

def setup_logging() -> logging.Logger:
    """Configure a dual-sink logger (file + console), matching the style
    used by src/scraper.py and scripts/load_to_postgres.py."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_file = LOG_DIR / f"yolo_detect_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logger = logging.getLogger("yolo_detect")
    logger.setLevel(logging.DEBUG)

    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(ch)
    logger.info("Logger initialised. Writing logs to: %s", log_file)
    return logger


logger = setup_logging()


# ---------------------------------------------------------------------------
# DISCOVERY
# ---------------------------------------------------------------------------

def discover_images() -> list[Path]:
    """
    Walk data/raw/images/<channel_name>/<message_id>.jpg and collect every
    valid image file produced by Task 1's scraper.
    """
    if not IMAGE_ROOT.exists():
        logger.warning(
            "Image root does not exist: %s -- nothing to process.", IMAGE_ROOT
        )
        return []

    images = sorted(
        p for p in IMAGE_ROOT.rglob("*") if p.suffix.lower() in VALID_IMAGE_SUFFIXES
    )
    logger.info("Discovered %d image(s) under %s", len(images), IMAGE_ROOT)
    return images


def parse_image_metadata(image_path: Path) -> tuple[str, int] | None:
    """
    Derive (channel_name, message_id) from the storage path produced by
    Task 1's scraper:
        data/raw/images/<channel_name>/<message_id>.jpg

    Returns
    -------
    tuple[str, int] or None
        (channel_name, message_id), or None if the path doesn't match the
        expected convention (logged and skipped rather than raising).
    """
    try:
        channel_name = image_path.parent.name
        message_id = int(image_path.stem)
        return channel_name, message_id
    except (ValueError, IndexError):
        logger.warning(
            "Could not parse channel/message_id from path: %s -- skipping.",
            image_path,
        )
        return None


# ---------------------------------------------------------------------------
# CLASSIFICATION SCHEME
# ---------------------------------------------------------------------------

def classify_image(detected_classes: set[str]) -> str:
    """
    Apply the Task 3 classification scheme based on the set of distinct
    object classes detected in an image.

        promotional      -- person + product/container both detected
        product_display   -- product/container detected, no person
        lifestyle         -- person detected, no product/container
        other              -- neither detected

    Parameters
    ----------
    detected_classes : set[str]
        Distinct COCO class names detected in the image (above threshold).

    Returns
    -------
    str
        One of: 'promotional', 'product_display', 'lifestyle', 'other'.
    """
    has_person = bool(detected_classes & PERSON_CLASSES)
    has_product = bool(detected_classes & PRODUCT_CLASSES)

    if has_person and has_product:
        return "promotional"
    if has_product and not has_person:
        return "product_display"
    if has_person and not has_product:
        return "lifestyle"
    return "other"


# ---------------------------------------------------------------------------
# PER-IMAGE INFERENCE
# ---------------------------------------------------------------------------

def run_detection(model: YOLO, image_path: Path) -> list[dict[str, Any]]:
    """
    Run YOLOv8 inference on a single image and return one row per detected
    object above CONFIDENCE_THRESHOLD, each carrying the same derived
    image_category. If nothing clears the threshold, a single
    'no_detection' placeholder row is emitted so every scanned image is
    still represented in the output CSV (important for the Task 3 analysis
    question on visual-content volume per channel).

    Parameters
    ----------
    model : YOLO
        Loaded YOLOv8 model instance.
    image_path : Path
        Path to the image file to run inference on.

    Returns
    -------
    list[dict[str, Any]]
        Zero or more CSV-ready row dictionaries for this image.
    """
    metadata = parse_image_metadata(image_path)
    if metadata is None:
        return []
    channel_name, message_id = metadata

    try:
        results = model.predict(
            source=str(image_path), conf=CONFIDENCE_THRESHOLD, verbose=False
        )
    except Exception as exc:  # noqa: BLE001
        logger.error("YOLO inference failed for %s: %s", image_path, exc)
        return []

    result = results[0]
    names = result.names  # class_id -> class_name mapping

    detections: list[tuple[str, float]] = []
    for box in result.boxes:
        class_id = int(box.cls[0])
        confidence = float(box.conf[0])
        class_name = names.get(class_id, str(class_id))
        detections.append((class_name, confidence))

    detected_classes = {cls for cls, _ in detections}
    image_category = classify_image(detected_classes)

    relative_path = str(image_path.relative_to(BASE_DIR))
    rows: list[dict[str, Any]] = []

    if not detections:
        rows.append(
            {
                "image_path": relative_path,
                "channel_name": channel_name,
                "message_id": message_id,
                "detected_class": "no_detection",
                "confidence_score": 0.0,
                "image_category": image_category,
            }
        )
    else:
        for class_name, confidence in detections:
            rows.append(
                {
                    "image_path": relative_path,
                    "channel_name": channel_name,
                    "message_id": message_id,
                    "detected_class": class_name,
                    "confidence_score": round(confidence, 4),
                    "image_category": image_category,
                }
            )

    return rows


# ---------------------------------------------------------------------------
# MAIN ORCHESTRATOR
# ---------------------------------------------------------------------------

def main() -> None:
    """
    Entry point: loads the YOLOv8n model, runs inference across every image
    in the data lake, and writes all detection rows to a single CSV file.
    """
    logger.info("=== Starting YOLOv8 object detection pipeline ===")
    start_time = datetime.now(timezone.utc)

    images = discover_images()
    if not images:
        logger.warning("No images found. Exiting without running detection.")
        return

    logger.info("Loading YOLO model: %s", MODEL_NAME)
    model = YOLO(MODEL_NAME)

    all_rows: list[dict[str, Any]] = []
    for idx, image_path in enumerate(images, start=1):
        rows = run_detection(model, image_path)
        all_rows.extend(rows)

        if idx % 50 == 0:
            logger.info("Processed %d / %d images...", idx, len(images))

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "image_path",
        "channel_name",
        "message_id",
        "detected_class",
        "confidence_score",
        "image_category",
    ]

    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(all_rows)

    elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()
    logger.info(
        "=== Detection complete in %.1fs | Images: %d | Rows written: %d -> %s ===",
        elapsed,
        len(images),
        len(all_rows),
        OUTPUT_CSV.relative_to(BASE_DIR),
    )


# ---------------------------------------------------------------------------
# ENTRYPOINT
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    main()