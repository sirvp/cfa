"""
db.py — SQLite connection, schema and CSV restore shared by all pipeline steps.
"""

import json
import logging
import os
import sqlite3
from datetime import datetime, timezone

import pandas as pd

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_reviews (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    source       TEXT    NOT NULL,
    review_id    TEXT    NOT NULL,
    author       TEXT,
    rating       INTEGER,
    body         TEXT,
    app_version  TEXT,
    date_posted  TEXT    NOT NULL,
    ingested_at  TEXT    NOT NULL,
    is_processed INTEGER NOT NULL DEFAULT 0,
    UNIQUE(source, review_id)
);
CREATE INDEX IF NOT EXISTS idx_raw_reviews_author ON raw_reviews(source, author);

CREATE TABLE IF NOT EXISTS insights (
    review_id    TEXT NOT NULL,
    source       TEXT NOT NULL,
    topics       TEXT NOT NULL,
    sentiment    TEXT NOT NULL,
    insight      TEXT NOT NULL,
    processed_at TEXT NOT NULL,
    PRIMARY KEY (review_id, source)
);

CREATE TABLE IF NOT EXISTS anomaly_log (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    topic         TEXT    NOT NULL,
    source        TEXT    NOT NULL,
    current_count INTEGER NOT NULL,
    expected_avg  REAL    NOT NULL,
    detected_at   TEXT    NOT NULL
);
"""


def get_db_connection(db_path: str) -> sqlite3.Connection:
    """Open a SQLite connection with WAL mode and Row factory enabled."""
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def initialise_db(conn: sqlite3.Connection) -> None:
    """Create all tables if they do not exist. Safe to call on every run."""
    conn.executescript(SCHEMA)
    conn.commit()


def restore_from_csv(conn: sqlite3.Connection, csv_path: str) -> int:
    """Add reviews that are in the published CSV but missing from the database.

    reviews.db is only a cache (GitHub Actions can evict it, and a local copy
    goes stale). Without this, a missing or old database would be exported over
    the full published dataset, and every review would be analysed again.

    Returns:
        Number of reviews restored.
    """
    if not os.path.exists(csv_path):
        return 0
    df = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    now = datetime.now(timezone.utc).isoformat()
    # Git may check the CSV out with Windows line endings inside review text.
    df["body"] = df["body"].str.replace("\r\n", "\n")

    before = conn.execute("SELECT COUNT(*) FROM insights").fetchone()[0]
    conn.executemany(
        """
        INSERT INTO raw_reviews
            (source, review_id, author, rating, body, app_version, date_posted,
             ingested_at, is_processed)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
        ON CONFLICT(source, review_id) DO UPDATE SET is_processed = 1
        """,
        [
            (r.source, r.review_id, r.author, int(float(r.rating)) if r.rating else None,
             r.body, r.app_version or None, r.date_posted, now)
            for r in df.itertuples()
        ],
    )
    conn.executemany(
        "INSERT OR IGNORE INTO insights VALUES (?, ?, ?, ?, ?, ?)",
        [
            (r.review_id, r.source, r.topics or json.dumps(["other"]), r.sentiment, r.insight, now)
            for r in df.itertuples()
        ],
    )
    conn.commit()
    restored = conn.execute("SELECT COUNT(*) FROM insights").fetchone()[0] - before
    if restored:
        logger.info("Restored %d reviews from %s", restored, csv_path)
    return restored
