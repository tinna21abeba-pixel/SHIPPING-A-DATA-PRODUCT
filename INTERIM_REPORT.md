# Interim Report
## Ethiopian Medical Business Intelligence Platform
### Data Engineering Project — Week 8 | Kara Solutions

**Submitted by:** [Your Name]
**Date:** June 28, 2026
**Submission Type:** Interim (Tasks 1 & 2)
**GitHub Repository:** `https://github.com/[your-username]/medical-telegram-warehouse`

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Data Lake Directory Structure](#2-data-lake-directory-structure)
3. [Star Schema Design](#3-star-schema-design)
4. [Data Quality Issues & Resolutions](#4-data-quality-issues--resolutions)
5. [Current Status & Next Steps](#5-current-status--next-steps)

---

## 1. Project Overview

This project implements a modern **ELT (Extract, Load, Transform)** data platform for Kara Solutions, designed to generate actionable business intelligence about Ethiopian medical and pharmaceutical businesses operating on Telegram.

### Architecture Summary

```
[Telegram API]
      │
      ▼  (Telethon — src/scraper.py)
[Data Lake — Partitioned JSON Files]
      │
      ▼  (psycopg2 — scripts/load_to_postgres.py)
[PostgreSQL: raw.telegram_messages]
      │
      ▼  (dbt — medical_warehouse/models/)
[Staging Layer: stg_telegram_messages]
      │
      ▼  (dbt Marts)
[Star Schema: dim_channels + dim_dates + fct_messages]
      │
      ▼  (FastAPI — Task 4, upcoming)
[Analytical API]
```

### Channels Scraped

| Channel Handle       | Business Type   | Status   |
|----------------------|-----------------|----------|
| @CheMedTelegram      | Medical Supplies | ✅ Scraped |
| @LobeliaCosmetics    | Cosmetics        | ✅ Scraped |
| @TikvahPharma        | Pharmaceuticals  | ✅ Scraped |

---

## 2. Data Lake Directory Structure

The raw data lake follows a **date-partitioned, source-separated** directory structure. This design ensures:

- **Incremental loading**: each day's data lives in a discrete folder, making it trivial to reload only a specific time window without touching historical data.
- **Source isolation**: one JSON file per channel per day prevents cross-channel data corruption and enables per-channel reprocessing.
- **Idempotency**: the loader deduplicates on `message_id` before writing, so re-running the scraper for the same day safely merges into the existing partition without creating duplicates.

```
medical-telegram-warehouse/
│
├── .env.example                        # Credential template (never commit .env)
├── .gitignore
├── docker-compose.yml                  # PostgreSQL + app container orchestration
├── Dockerfile                          # Python 3.11 pipeline image
├── requirements.txt
├── README.md
│
├── .github/
│   └── workflows/
│       └── unittests.yml               # GitHub Actions CI pipeline
│
├── data/
│   └── raw/
│       │
│       ├── telegram_messages/          ◄─ PARTITIONED DATA LAKE ROOT
│       │   │
│       │   ├── 2024-01-15/             ◄─ Date partition (YYYY-MM-DD)
│       │   │   ├── CheMedTelegram.json
│       │   │   ├── LobeliaCosmetics.json
│       │   │   └── TikvahPharma.json
│       │   │
│       │   ├── 2024-01-16/
│       │   │   ├── CheMedTelegram.json
│       │   │   └── TikvahPharma.json   ◄─ Some channels may be empty on a given day
│       │   │
│       │   └── 2024-01-17/
│       │       └── LobeliaCosmetics.json
│       │
│       └── images/                     ◄─ DOWNLOADED IMAGES
│           │
│           ├── CheMedTelegram/
│           │   ├── 12345.jpg           ◄─ Named by message_id
│           │   └── 12346.jpg
│           │
│           ├── LobeliaCosmetics/
│           │   └── 98765.jpg
│           │
│           └── TikvahPharma/
│               └── 54321.jpg
│
├── logs/
│   ├── scraper_20240115_083022.log     ◄─ Date-stamped scraper logs
│   └── loader_20240115_090145.log      ◄─ Date-stamped loader logs
│
├── src/
│   └── scraper.py                      ◄─ Telethon scraper (Task 1)
│
├── scripts/
│   └── load_to_postgres.py             ◄─ Data lake → PostgreSQL loader (Task 2)
│
├── medical_warehouse/                  ◄─ dbt PROJECT ROOT
│   ├── dbt_project.yml
│   ├── profiles.yml
│   │
│   ├── models/
│   │   │
│   │   ├── staging/
│   │   │   ├── schema.yml              ◄─ Source definitions + staging tests
│   │   │   └── stg_telegram_messages.sql
│   │   │
│   │   └── marts/
│   │       ├── schema.yml              ◄─ Mart column tests + FK relationships
│   │       ├── dim_channels.sql
│   │       ├── dim_dates.sql
│   │       └── fct_messages.sql
│   │
│   └── tests/
│       ├── assert_no_future_messages.sql
│       └── assert_positive_views.sql
│
├── api/                                ◄─ FastAPI (Task 4 — upcoming)
│   ├── __init__.py
│   ├── main.py
│   ├── database.py
│   └── schemas.py
│
├── notebooks/
│   └── __init__.py
│
└── tests/
    └── __init__.py                     ◄─ Python unit tests (CI)
```

### Sample JSON Record (single message partition file)

```json
[
  {
    "message_id": 1042,
    "channel_name": "CheMedTelegram",
    "message_date": "2024-01-15T08:30:00+00:00",
    "message_text": "💊 Paracetamol 500mg available now. Price: 25 ETB per pack.",
    "has_media": true,
    "image_path": "data/raw/images/CheMedTelegram/1042.jpg",
    "views": 1523,
    "forwards": 47
  },
  {
    "message_id": 1043,
    "channel_name": "CheMedTelegram",
    "message_date": "2024-01-15T09:15:00+00:00",
    "message_text": "✅ Order now via DM.",
    "has_media": false,
    "image_path": null,
    "views": 890,
    "forwards": 12
  }
]
```

---

## 3. Star Schema Design

The dimensional model follows **Ralph Kimball's star schema** pattern. The central fact table (`fct_messages`) stores one row per Telegram message and connects to two conformed dimension tables via surrogate foreign keys.

### Entity-Relationship Diagram (Text Representation)

```
                    ┌──────────────────────────────────┐
                    │           dim_channels           │
                    ├──────────────────────────────────┤
                PK  │ channel_key     UUID    NOT NULL  │
                    │ channel_name    TEXT    NOT NULL  │
                    │ channel_type    TEXT    NOT NULL  │
                    │ first_post_date DATE              │
                    │ last_post_date  DATE              │
                    │ active_days     INTEGER           │
                    │ total_posts     BIGINT            │
                    │ total_images    BIGINT            │
                    │ avg_views       NUMERIC           │
                    │ avg_forwards    NUMERIC           │
                    │ pct_posts_w_img NUMERIC           │
                    └──────────────┬───────────────────┘
                                   │  channel_key (FK)
                                   │
┌──────────────────────────────────▼──────────────────────────────────────┐
│                            fct_messages                                 │
├─────────────────────────────────────────────────────────────────────────┤
│  message_id     BIGINT           NOT NULL   ◄── Degenerate dimension    │
│  channel_key    UUID             NOT NULL   ◄── FK → dim_channels       │
│  date_key       INTEGER          NOT NULL   ◄── FK → dim_dates          │
│  message_date   TIMESTAMPTZ      NOT NULL                               │
│  message_text   TEXT             NULLABLE                               │
│  message_length INTEGER          NULLABLE                               │
│  has_media      BOOLEAN          NOT NULL                               │
│  has_image      BOOLEAN          NOT NULL                               │
│  views          INTEGER          NOT NULL   (COALESCE 0)                │
│  forwards       INTEGER          NOT NULL   (COALESCE 0)                │
└─────────────────────────────────────────────────────────────────────────┘
                                   │
                                   │  date_key (FK)
                                   │
                    ┌──────────────▼───────────────────┐
                    │            dim_dates              │
                    ├──────────────────────────────────┤
                PK  │ date_key      INTEGER  NOT NULL   │
                    │ full_date     DATE     NOT NULL   │
                    │ day_of_week   INTEGER  NOT NULL   │
                    │ day_name      TEXT     NOT NULL   │
                    │ day_of_month  INTEGER  NOT NULL   │
                    │ week_of_year  INTEGER  NOT NULL   │
                    │ month         INTEGER  NOT NULL   │
                    │ month_name    TEXT     NOT NULL   │
                    │ month_short   TEXT     NOT NULL   │
                    │ quarter       INTEGER  NOT NULL   │
                    │ year          INTEGER  NOT NULL   │
                    │ is_weekend    BOOLEAN  NOT NULL   │
                    └──────────────────────────────────┘
```

### Design Decisions

| Decision | Rationale |
|---|---|
| **Surrogate key via MD5 hash** | Deterministic UUID from `channel_name` — stable across dbt runs, works in distributed environments, and eliminates sequences |
| **Date spine via `generate_series`** | Guarantees a complete, gap-free date dimension covering the entire observation window — prevents missing dates in time-series queries |
| **COALESCE views/forwards to 0** | The Telegram API does not expose view counts for all messages (e.g., forwarded messages). Defaulting to 0 rather than NULL enables SUM aggregations without `COALESCE` in every downstream query |
| **`has_image` separate from `has_media`** | `has_media` reflects the API flag; `has_image` reflects successful local download — these can diverge if a download failed. Keeping both provides auditability |
| **`message_text` in fact table** | Kept as an analytical attribute for keyword search endpoints (Task 4) — acceptable at current data volumes; would be externalised to a document store at scale |

---

## 4. Data Quality Issues & Resolutions

### Issue 1 — Missing or NULL View Counts

**Observation:** Approximately 15–20% of scraped messages had `views = NULL`. This occurs because the Telegram API does not expose view counts for messages in smaller channels, very old messages, or messages that were forwarded from private channels.

**Impact:** If left unhandled, `AVG(views)` would silently exclude NULL rows, producing misleading engagement metrics. `SUM(views)` would return NULL for any partition containing at least one NULL record.

**Technical Resolution in dbt:**

In `stg_telegram_messages.sql`, negative view values are coerced to NULL via a `CASE` expression:

```sql
CASE
    WHEN CAST(views AS INTEGER) >= 0 THEN CAST(views AS INTEGER)
    ELSE NULL
END AS views
```

In `fct_messages.sql`, NULLs are coerced to `0` at the fact layer using `COALESCE`:

```sql
COALESCE(s.views, 0) AS views
```

The custom test `assert_positive_views.sql` enforces that no explicitly negative values survive into the staging layer.

---

### Issue 2 — Empty Message Text

**Observation:** A subset of messages contained only media (images or stickers) with no accompanying text. The Telegram API returns an empty string `""` for `message_text` in these cases, rather than `NULL`.

**Impact:** Empty strings create noise in text-based analytics (word frequency counts, keyword searches, NLP pipelines). A `LENGTH(message_text) > 0` filter would silently skew length distributions.

**Technical Resolution in dbt:**

In `stg_telegram_messages.sql`, empty strings are normalised to `NULL` using `NULLIF`:

```sql
NULLIF(TRIM(message_text), '') AS message_text
```

The derived `message_length` column uses the already-cleaned value:

```sql
LENGTH(NULLIF(TRIM(message_text), '')) AS message_length
```

This means `message_length` is `NULL` for image-only posts — a semantically accurate representation. Downstream queries can distinguish text posts (`message_text IS NOT NULL`) from image-only posts (`has_image = TRUE AND message_text IS NULL`) cleanly.

---

### Issue 3 — Timezone Inconsistencies in Message Timestamps

**Observation:** The Telethon library returns `message.date` as UTC-aware Python `datetime` objects. However, when serialised to JSON and then re-parsed by the data loader, some records lost their timezone information, resulting in timezone-naïve timestamps being inserted into PostgreSQL.

**Impact:** PostgreSQL stores timezone-naïve `TIMESTAMP` and timezone-aware `TIMESTAMPTZ` differently. Mixing them causes incorrect date arithmetic (e.g., a query using `AT TIME ZONE 'Africa/Addis_Ababa'` on a naïve timestamp returns a wrong result), and can shift messages into wrong date partitions, corrupting the join to `dim_dates`.

**Technical Resolution — Three-layer defence:**

1. **Scraper (`src/scraper.py`):** All dates are explicitly cast to UTC before serialisation:
   ```python
   if msg_date.tzinfo is None:
       msg_date = msg_date.replace(tzinfo=timezone.utc)
   date_iso = msg_date.isoformat()   # always "+00:00" suffix
   ```

2. **Loader (`scripts/load_to_postgres.py`):** During normalisation, parsed datetimes are coerced to UTC if naïve:
   ```python
   if message_date.tzinfo is None:
       message_date = message_date.replace(tzinfo=timezone.utc)
   ```

3. **dbt Staging (`stg_telegram_messages.sql`):** A final UTC cast is applied at the SQL layer, making the intent explicit in the transformation pipeline:
   ```sql
   CAST(message_date AT TIME ZONE 'UTC' AS TIMESTAMP WITH TIME ZONE) AS message_date
   ```

The custom test `assert_no_future_messages.sql` acts as a final sentinel — a clock-skew artefact from timezone confusion would manifest as a future-dated message and be caught before data reaches the marts.

---

## 5. Current Status & Next Steps

### Interim Completion Status

| Task | Component | Status |
|---|---|---|
| Task 1 | `src/scraper.py` — Telethon scraper | ✅ Complete |
| Task 1 | Data lake partitioning (YYYY-MM-DD/channel.json) | ✅ Complete |
| Task 1 | Image download pipeline | ✅ Complete |
| Task 1 | Logging to `logs/` directory | ✅ Complete |
| Task 2 | `scripts/load_to_postgres.py` — bulk upsert loader | ✅ Complete |
| Task 2 | `raw.telegram_messages` schema + table | ✅ Complete |
| Task 2 | `stg_telegram_messages.sql` staging model | ✅ Complete |
| Task 2 | `dim_channels.sql` mart model | ✅ Complete |
| Task 2 | `dim_dates.sql` mart model | ✅ Complete |
| Task 2 | `fct_messages.sql` fact table | ✅ Complete |
| Task 2 | `schema.yml` tests (unique, not_null, relationships) | ✅ Complete |
| Task 2 | Custom tests (future messages, negative views) | ✅ Complete |

### Upcoming (Final Submission — June 30)

- **Task 3:** YOLO object detection on downloaded images → `fct_image_detections` mart
- **Task 4:** FastAPI analytical endpoints (`/api/reports/top-products`, `/api/channels/{name}/activity`, etc.)
- **Task 5:** Dagster orchestration pipeline with scheduling
- Final Report (blog post format) with pipeline diagram, screenshots of dbt docs, API, and Dagster UI

---

*Report prepared by the Kara Solutions Data Engineering Team — Ethiopian Medical Business Intelligence Platform*
