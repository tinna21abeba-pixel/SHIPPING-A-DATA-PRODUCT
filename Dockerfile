# Dockerfile
# ===========
# Python 3.11 environment for the Ethiopian Medical Business Intelligence pipeline.

FROM python:3.11-slim

# Metadata
LABEL maintainer="Kara Solutions Data Engineering Team"
LABEL project="Ethiopian Medical Business Intelligence Platform"

# Prevent Python from writing .pyc files and buffering stdout
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Install system dependencies required by psycopg2 and Pillow (for YOLO)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    libgl1 \
    libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# Copy project source
COPY . .

# Create required directories
RUN mkdir -p data/raw/telegram_messages data/raw/images logs

# Default command (override in docker-compose or CLI)
CMD ["python", "src/scraper.py"]
