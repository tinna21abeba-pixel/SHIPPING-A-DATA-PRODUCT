"""Database connection helpers for the analytical API."""

import os
from typing import Optional

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine


def get_database_url() -> str:
    database_url = os.getenv("DATABASE_URL")
    if database_url:
        return database_url

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    dbname = os.getenv("POSTGRES_DB", "medical_warehouse")
    user = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "")

    if password:
        return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"
    return f"postgresql://{user}@{host}:{port}/{dbname}"


DATABASE_URL = get_database_url()
ENGINE: Engine = create_engine(DATABASE_URL, future=True)
DB_SCHEMA = os.getenv("DB_SCHEMA", "marts")


def get_connection() -> Connection:
    return ENGINE.connect()


def table_exists(table_name: str, schema: Optional[str] = None) -> bool:
    query = text(
        "SELECT 1 FROM information_schema.tables "
        "WHERE table_schema = :schema AND table_name = :table_name"
    )
    schema = schema or DB_SCHEMA
    with get_connection() as conn:
        result = conn.execute(query, {"schema": schema, "table_name": table_name})
        return result.first() is not None
