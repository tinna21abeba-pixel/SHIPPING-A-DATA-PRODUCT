# Ethiopian Medical Business Intelligence Platform

**An end-to-end ELT (Extract, Load, Transform) data pipeline for medical product intelligence from Telegram.**

Built with: **Telethon** • **PostgreSQL** • **dbt** • **YOLOv8** • **FastAPI** • **Dagster** • **Docker**

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Project Structure](#project-structure)
- [Configuration](#configuration)
- [Usage](#usage)
- [API Documentation](#api-documentation)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)

---

## Overview

This platform automatically extracts market intelligence from Ethiopian medical and pharmaceutical Telegram channels, transforms the data into a dimensional warehouse, enriches it with AI-powered image analysis, and exposes insights through a REST API.

**Use Cases:**
- Track top medical products mentioned across channels
- Monitor channel engagement trends (views, forwards, visual content)
- Search for messages containing specific keywords or products
- Analyze visual content patterns (promotional vs. product display)
- Generate automated reports for decision makers

**Key Features:**
- ✅ Automated daily data scraping (Telethon + Telegram API)
- ✅ Data quality validation (12+ tests across all layers)
- ✅ Dimensional star schema for fast analytics (dbt)
- ✅ Computer vision enrichment (YOLOv8 object detection)
- ✅ 4 analytical API endpoints (FastAPI + Pydantic)
- ✅ Orchestrated pipeline (Dagster)
- ✅ Containerized deployment (Docker + Docker Compose)

---

## Architecture

```
Telegram Channels
       ↓ (Telethon)
    Data Lake (Partitioned JSON)
       ↓ (psycopg2)
PostgreSQL: raw.telegram_messages
       ↓ (dbt)
Staging + Dimensional Star Schema
       ├→ Image Analysis (YOLOv8)
       │     ↓
       └→ fct_image_detections
       ↓ (FastAPI)
Analytical API (4 endpoints)
       ↓ (Dagster)
Orchestrated Pipeline
```

---

## Quick Start

### Prerequisites

- **Python 3.10+**
- **PostgreSQL 13+**
- **Docker & Docker Compose** (optional, for containerized setup)
- **Git**

### 1. Clone Repository

```bash
git clone https://github.com/[your-username]/medical-telegram-warehouse.git
cd medical-telegram-warehouse
```

### 2. Set Up Environment

#### Option A: Docker Compose (Recommended)

```bash
# Copy environment template
cp .env.example .env

# Edit .env with your Telegram API credentials
nano .env

# Build and start services
docker-compose up -d

# Verify services
docker-compose ps
```

#### Option B: Local Setup

```bash
# Create Python virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Set up PostgreSQL locally
createdb medical_warehouse

# Copy and edit environment file
cp .env.example .env
nano .env  # Add Telegram API credentials & DB connection
```

### 3. Get Telegram API Credentials

1. Go to [my.telegram.org](https://my.telegram.org/)
2. Sign in with your phone number
3. Go to **Settings** → **API development tools**
4. Create a new app:
   - **App title:** `Medical Warehouse`
   - **Short name:** `med-warehouse`
5. You'll receive:
   - **api_id** (numeric)
   - **api_hash** (string)
6. Add to `.env`:
   ```
   TELEGRAM_API_ID=12345678
   TELEGRAM_API_HASH=abcd1234efgh5678ijkl9012mnop3456
   ```

### 4. Run the Pipeline

```bash
# Using Dagster (recommended for orchestration)
dagster dev -f pipeline.py
# Open http://localhost:3000 in your browser
# Click "Launch Run" to execute pipeline

# Or run individual stages:

# 1. Scrape Telegram data
python scraper.py

# 2. Load raw data to PostgreSQL
python load_to_postgres.py

# 3. Run dbt transformations
dbt build --profiles-dir .

# 4. Run YOLO object detection
python src/yolo_detect.py

# 5. Load YOLO results
python scripts/load_yolo_detections.py

# 6. Start API server
uvicorn api.main:app --reload --host 0.0.0.0 --port 8000
```

### 5. Access Services

| Service | URL | Purpose |
|---------|-----|---------|
| **API** | http://localhost:8000 | REST endpoints for analytics |
| **API Docs** | http://localhost:8000/docs | Swagger UI + OpenAPI schema |
| **dbt Docs** | http://localhost:8000/dbt-docs | Data lineage & descriptions |
| **Dagster** | http://localhost:3000 | Pipeline orchestration & monitoring |
| **PostgreSQL** | localhost:5432 | Raw data + warehouse |

---

## Project Structure

```
medical-telegram-warehouse/
│
├── .env                              # Secrets (DO NOT COMMIT)
├── .env.example                      # Template for .env
├── .gitignore                        # Git exclusions
│
├── docker-compose.yml                # Multi-container orchestration
├── Dockerfile                        # Python 3.11 + dependencies
├── requirements.txt                  # Python package versions
│
├── README.md                         # This file
├── INTERIM_REPORT.md                 # Interim submission report
├── FINAL_REPORT.md                   # Final submission report
│
├── scraper.py                        # Task 1: Telegram data extraction
├── load_to_postgres.py               # Task 2: Raw data loading
├── pipeline.py                       # Task 5: Dagster orchestration
│
├── dbt_project.yml                   # dbt project metadata
├── profiles.yml                      # dbt + PostgreSQL connection
│
├── models/
│   ├── staging/
│   │   ├── schema.yml               # Source definitions & tests
│   │   └── stg_telegram_messages.sql # Cleaning & standardisation
│   │
│   ├── marts/
│   │   ├── schema.yml               # Dimension & fact tests
│   │   ├── dim_channels.sql         # Channel dimension
│   │   ├── dim_dates.sql            # Date dimension
│   │   ├── fct_messages.sql         # Message fact table
│   │   └── fct_image_detections.sql # Image detection fact table
│
├── tests/
│   ├── assert_no_future_messages.sql # Business rule: no future dates
│   └── assert_positive_views.sql     # Business rule: non-negative counts
│
├── api/
│   ├── __init__.py
│   ├── main.py                       # FastAPI app + 4 endpoints
│   ├── database.py                   # SQLAlchemy connection
│   └── schemas.py                    # Pydantic request/response models
│
├── src/
│   ├── __init__.py
│   └── yolo_detect.py               # Task 3: Object detection + image classification
│
├── scripts/
│   ├── __init__.py
│   └── load_yolo_detections.py      # Load detection results to warehouse
│
├── data/
│   └── raw/
│       ├── telegram_messages/        # Partitioned JSON files
│       │   └── 2024-06-28/
│       │       ├── CheMedTelegram.json
│       │       ├── LobeliaCosmetics.json
│       │       └── TikvahPharma.json
│       │
│       ├── images/                   # Downloaded images
│       │   ├── CheMedTelegram/
│       │   ├── LobeliaCosmetics/
│       │   └── TikvahPharma/
│       │
│       └── processed/                # Processed outputs (YOLO CSV, etc.)
│
├── logs/                             # Execution logs (gitignored)
│
└── .github/
    └── workflows/
        └── unittests.yml             # GitHub Actions CI pipeline
```

---

## Configuration

### Environment Variables (`.env`)

Create `.env` from `.env.example` and configure:

```bash
# ── Telegram API ──────────────────────────────────────────────────────
TELEGRAM_API_ID=your_api_id_here
TELEGRAM_API_HASH=your_api_hash_here
TELEGRAM_PHONE=+1234567890          # Your phone number registered with Telegram

# ── PostgreSQL ────────────────────────────────────────────────────────
POSTGRES_HOST=localhost              # localhost for local, service name for Docker
POSTGRES_PORT=5432
POSTGRES_DB=medical_warehouse
POSTGRES_USER=postgres
POSTGRES_PASSWORD=secure_password    # Change this!

# ── dbt ────────────────────────────────────────────────────────────────
DBT_PROFILE_NAME=medical_warehouse

# ── FastAPI ────────────────────────────────────────────────────────────
API_HOST=0.0.0.0
API_PORT=8000

# ── Logging ────────────────────────────────────────────────────────────
LOG_LEVEL=INFO                       # DEBUG, INFO, WARNING, ERROR, CRITICAL
```

### Telegram Channels to Scrape

Edit `TARGET_CHANNELS` in `scraper.py`:

```python
TARGET_CHANNELS = [
    "@CheMedTelegram",          # Medical supplies
    "@LobeliaCosmetics",        # Cosmetics & health products
    "@TikvahPharma",            # Pharmaceuticals
    # Add more channels here...
]
```

---

## Usage

### 1. Daily Data Collection

**Automated (via Dagster):**
```bash
dagster dev -f pipeline.py
# In UI, set up schedule: daily 2 AM UTC
```

**Manual (shell scripts):**
```bash
# Extract + Load
python scraper.py && python load_to_postgres.py

# Transform
dbt build --profiles-dir .

# Enrich + Expose
python src/yolo_detect.py
python scripts/load_yolo_detections.py
```

### 2. Query the Data Warehouse

```bash
# Connect to PostgreSQL
psql -h localhost -U postgres -d medical_warehouse

# List tables
\dt marts.*;

# Query top products
SELECT message_id, channel_name, message_text, views
FROM marts.fct_messages
ORDER BY views DESC
LIMIT 10;

# Channel stats
SELECT c.channel_name, COUNT(*) AS posts, AVG(f.views) AS avg_views
FROM marts.fct_messages f
JOIN marts.dim_channels c ON f.channel_key = c.channel_key
GROUP BY c.channel_name;
```

### 3. Use the Analytical API

```bash
# Top products
curl http://localhost:8000/api/reports/top-products?limit=10

# Channel activity
curl http://localhost:8000/api/channels/CheMedTelegram/activity?days=30

# Search messages
curl http://localhost:8000/api/search/messages?query=paracetamol&limit=20

# Visual content stats
curl http://localhost:8000/api/reports/visual-content

# Interactive docs
open http://localhost:8000/docs
```

### 4. Run dbt Transformations

```bash
# Install packages
dbt deps

# Build and test
dbt build --profiles-dir .

# Build only (skip tests)
dbt build --profiles-dir . --no-tests

# Test only
dbt test --profiles-dir .

# Generate documentation
dbt docs generate
dbt docs serve  # Accessible at http://localhost:8000
```

### 5. Monitor Pipeline Execution

```bash
# Dagster UI
dagster dev -f pipeline.py
# Navigate to http://localhost:3000

# View logs
tail -f logs/scraper_*.log
tail -f logs/loader_*.log
tail -f logs/yolo_detect_*.log
```

---

## API Documentation

### Base URL
```
http://localhost:8000
```

### Authentication
Currently no authentication (local development). For production, add API key validation in `api/main.py`.

### Endpoints

#### 1. Top Products
**GET** `/api/reports/top-products?limit=10`

Returns the most frequently mentioned terms in message text.

**Parameters:**
- `limit` (int, 1-50, default: 10) — Number of top products to return

**Response:**
```json
[
  {"term": "paracetamol", "mentions": 342},
  {"term": "amoxicillin", "mentions": 278}
]
```

**Example:**
```bash
curl http://localhost:8000/api/reports/top-products?limit=5
```

---

#### 2. Channel Activity
**GET** `/api/channels/{channel_name}/activity?days=30`

Returns posting activity and trend metrics for a specific channel.

**Parameters:**
- `channel_name` (string, path) — Channel name (e.g., "CheMedTelegram")
- `days` (int, 1-90, default: 30) — Days of activity to return

**Response:**
```json
{
  "summary": {
    "channel_name": "CheMedTelegram",
    "total_posts": 1523,
    "messages_with_image": 487,
    "pct_images": 32.0,
    "avg_views": 456.7,
    "avg_forwards": 12.3
  },
  "recent_activity": [
    {
      "date": "2024-06-28",
      "post_count": 45,
      "avg_views": 523.2,
      "avg_forwards": 14.1
    }
  ]
}
```

**Example:**
```bash
curl http://localhost:8000/api/channels/CheMedTelegram/activity?days=30
```

---

#### 3. Message Search
**GET** `/api/search/messages?query=paracetamol&limit=20`

Searches for messages containing a specific keyword.

**Parameters:**
- `query` (string, required, min: 2 chars) — Search keyword
- `limit` (int, 1-100, default: 20) — Max results to return

**Response:**
```json
[
  {
    "message_id": 123456,
    "channel_name": "CheMedTelegram",
    "message_date": "2024-06-28T14:32:00Z",
    "message_text": "New paracetamol shipment arrived. 500mg tablets. ETB 2.5 per unit.",
    "has_image": true,
    "views": 542,
    "forwards": 18
  }
]
```

**Example:**
```bash
curl http://localhost:8000/api/search/messages?query=paracetamol&limit=5
```

---

#### 4. Visual Content Statistics
**GET** `/api/reports/visual-content`

Returns visual content statistics across all channels and image categories.

**Parameters:** None

**Response:**
```json
{
  "channel_stats": [
    {
      "channel_name": "CheMedTelegram",
      "total_messages": 1523,
      "messages_with_image": 487,
      "pct_with_image": 32.0
    }
  ],
  "category_breakdown": [
    {"image_category": "product_display", "count": 342},
    {"image_category": "promotional", "count": 187}
  ]
}
```

**Example:**
```bash
curl http://localhost:8000/api/reports/visual-content
```

---

## Troubleshooting

### Issue: "Cannot connect to PostgreSQL"

**Solution:**
```bash
# Check if PostgreSQL is running
docker-compose ps  # or pg_ctl status if local

# Verify credentials in .env
cat .env | grep POSTGRES

# Try connecting directly
psql -h localhost -U postgres -d medical_warehouse
```

### Issue: "Scraper timeout or rate limited"

**Solution:**
```bash
# Check Telegram API status
# Add delays in scraper.py:
#   time.sleep(0.1)  # Between requests
#   time.sleep(1.0)  # Between channels

# Use smaller MESSAGE_LIMIT temporarily
# Try again later (Telegram limits reset hourly)
```

### Issue: "dbt build fails: table doesn't exist"

**Solution:**
```bash
# Ensure raw data was loaded
SELECT COUNT(*) FROM raw.telegram_messages;

# If empty, run:
python load_to_postgres.py

# Then retry dbt:
dbt build --profiles-dir . --no-tests
dbt test --profiles-dir .
```

### Issue: "API returns 404 for valid channel"

**Solution:**
```bash
# Verify channel exists in database
SELECT DISTINCT channel_name FROM marts.dim_channels;

# Check spelling matches exactly
curl http://localhost:8000/api/channels/CheMedTelegram/activity
```

### Issue: "YOLO detection takes too long"

**Solution:**
```bash
# Skip YOLO for now (optional):
# - It's non-blocking for main pipeline
# - Comes after dbt transforms

# Or switch to faster model:
# In src/yolo_detect.py:
#   MODEL_NAME = "yolov8n.pt"  # Current (fast)
#   MODEL_NAME = "yolov8s.pt"  # Slower, more accurate
```

### Debug Mode

Enable debug logging:
```bash
# In .env:
LOG_LEVEL=DEBUG

# Then run:
python scraper.py 2>&1 | tee debug.log
```

---

## Data Quality

### Tests Run by dbt

All tests are in `models/marts/schema.yml` and `tests/`.

**Run all tests:**
```bash
dbt test --profiles-dir .
```

**Expected output:**
```
16:45:30  Running with dbt=1.8.0
...
16:46:02 Completed successfully
16:46:02  Done. PASS=12 WARN=0 ERROR=0 SKIPPED=0
```

**If tests fail:**
```bash
# Re-run with --debug to see SQL:
dbt test --profiles-dir . --debug

# Check specific table:
SELECT * FROM raw.telegram_messages LIMIT 5;
SELECT * FROM marts.fct_messages LIMIT 5;
```

---

## Contributing

### Branch Strategy

```bash
# Create feature branch
git checkout -b feature/my-feature

# Make changes
git add .
git commit -m "feat: description of change"

# Push and create PR
git push origin feature/my-feature
```

### Code Style

- **Python:** Black formatter + isort imports
- **SQL:** Consistent snake_case names, indented for readability
- **YAML:** 2-space indentation (dbt convention)

### Testing Before Commit

```bash
# Run linters
black src/ api/
isort src/ api/

# Run dbt tests
dbt test --profiles-dir .

# Run API tests (if added)
pytest tests/
```

---

## License

This project is part of the Kara Solutions Data Engineering Challenge (June 2026).

---

## Support

**Questions or issues?**
- Check [TROUBLESHOOTING](#troubleshooting) section above
- Review [FINAL_REPORT.md](FINAL_REPORT.md) for architecture deep-dive
- Open GitHub Issue with:
  - What you tried
  - Error message + logs
  - Environment (Docker or local, OS, Python version)

---

**Last Updated:** June 30, 2026  
**Maintained By:** Kara Solutions Data Engineering Team
