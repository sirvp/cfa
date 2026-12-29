"""
ingest.py — Incremental ingestion of app review JSON files into SQLite.

Usage:
    python ingest.py <json_file_path> <AppStore|PlayStore|Trustpilot>

Example:
    python ingest.py Reviews/UtilityCompany_AppStore_Reviews_2025-10-07_180days.json AppStore
    python ingest.py Reviews/UtilityCompany_Playstore_Reviews_2025-10-07_180days.json PlayStore
    python ingest.py Reviews/UtilityCompany_Trustpilot_Reviews_2025-10-07_180days.json Trustpilot

Every review in the file is compared with the database and only new ones are
inserted. There is no date cursor: stores publish some reviews late, and a
cursor would skip those for good.
"""

import argparse
import hashlib
import json
import logging
import sqlite3
from datetime import datetime, timezone

from config import DB_PATH, SOURCES
from db import get_db_connection, initialise_db

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# SHA-256 review ID helpers
# ---------------------------------------------------------------------------


def compute_review_id(source: str, raw: dict) -> str:
    """Compute a stable SHA-256 hash that serves as a synthetic review ID.

    App Store has no native ID, and the Play Store scraper drops reviewId
    before saving. The hash is built from fields that uniquely identify a
    review within each source.

    Fields used:
        AppStore:  username + date + content
        PlayStore: userName + at + content

    Args:
        source: "AppStore" or "PlayStore".
        raw: The raw review dict from the JSON file.

    Returns:
        A 64-character lowercase hex string (SHA-256 digest).
    """
    if source == "AppStore":
        key = (
            (raw.get("username") or "")
            + (raw.get("date") or "")
            + (raw.get("content") or "")
        )
    elif source == "PlayStore":
        key = (
            (raw.get("userName") or "")
            + (raw.get("at") or "")
            + (raw.get("content") or "")
        )
    else:  # Trustpilot — prefer the native platform ID; fall back to content hash
        key = raw.get("id") or (
            (raw.get("username") or "")
            + (raw.get("date") or "")
            + (raw.get("content") or "")
        )
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Normalisation
# ---------------------------------------------------------------------------


def normalise_appstore(raw: dict) -> dict:
    """Normalise a raw App Store review dict into the shared schema.

    Source field mapping:
        username  → author
        content   → body
        rating    → rating  (cast from string to int)
        date      → date_posted
        version   → app_version
        source    → source  (preserved)

    Args:
        raw: A single review dict from the App Store JSON file.

    Returns:
        A normalised dict ready for insertion into raw_reviews.
    """
    rating = None
    try:
        rating = int(raw["rating"])
    except (KeyError, ValueError, TypeError):
        logger.warning("Could not parse App Store rating: %r", raw.get("rating"))

    return {
        "source": "AppStore",
        "author": raw.get("username", ""),
        "rating": rating,
        "body": raw.get("content", ""),
        "app_version": raw.get("version"),
        "date_posted": raw["date"],
    }


def normalise_playstore(raw: dict) -> dict:
    """Normalise a raw Play Store review dict into the shared schema.

    Source field mapping:
        userName   → author
        content    → body
        score      → rating  (already int)
        at         → date_posted
        appVersion → app_version  (may be None/null)
        Source     → source  (preserved)

    Args:
        raw: A single review dict from the Play Store JSON file.

    Returns:
        A normalised dict ready for insertion into raw_reviews.
    """
    return {
        "source": "PlayStore",
        "author": raw.get("userName", ""),
        "rating": raw.get("score"),
        "body": raw.get("content", ""),
        "app_version": raw.get("appVersion"),  # may be None — stored as SQL NULL
        "date_posted": raw["at"],
    }


def normalise_trustpilot(raw: dict) -> dict:
    """Normalise a raw Trustpilot review dict into the shared schema.

    Source field mapping:
        username → author
        content  → body
        rating   → rating  (already int)
        date     → date_posted
        (no app_version — Trustpilot is not an app store)

    Args:
        raw: A single review dict from the Trustpilot JSON file.

    Returns:
        A normalised dict ready for insertion into raw_reviews.
    """
    return {
        "source": "Trustpilot",
        "author": raw.get("username", ""),
        "rating": raw.get("rating"),
        "body": raw.get("content", "") or "",
        "app_version": None,
        "date_posted": raw["date"],
    }


# ---------------------------------------------------------------------------
# Deduplication + insertion
# ---------------------------------------------------------------------------


def review_exists(conn: sqlite3.Connection, normalised: dict, review_id: str) -> bool:
    """Check whether a review is already stored.

    Matches on review_id, or on the same author and text posted within 12 hours:
    files scraped by older versions carry local-time stamps, which gives the
    same review a different ID.

    Args:
        conn: An open SQLite connection.
        normalised: Output of a normalise_*() function.
        review_id: SHA-256 hash of the review.
    """
    row = conn.execute(
        """
        SELECT 1 FROM raw_reviews WHERE source = :source AND review_id = :review_id
        UNION ALL
        SELECT 1 FROM raw_reviews
        WHERE source = :source AND author = :author AND body = :body
          AND ABS(julianday(date_posted) - julianday(:date_posted)) < 0.5
        LIMIT 1
        """,
        {**normalised, "review_id": review_id},
    ).fetchone()
    return row is not None


def insert_review(
    conn: sqlite3.Connection, normalised: dict, review_id: str
) -> None:
    """Insert a single normalised review into raw_reviews.

    Sets ingested_at to the current UTC time. is_processed defaults to 0.

    Args:
        conn: An open SQLite connection.
        normalised: Output of normalise_appstore() or normalise_playstore().
        review_id: SHA-256 hash to use as the review_id column.
    """
    ingested_at = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """
        INSERT INTO raw_reviews
            (source, review_id, author, rating, body, app_version, date_posted, ingested_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            normalised["source"],
            review_id,
            normalised["author"],
            normalised["rating"],
            normalised["body"],
            normalised["app_version"],
            normalised["date_posted"],
            ingested_at,
        ),
    )


# ---------------------------------------------------------------------------
# File loading
# ---------------------------------------------------------------------------


def load_json_file(file_path: str) -> list:
    """Load and parse a JSON array from a file.

    Args:
        file_path: Path to the JSON file.

    Returns:
        A list of review dicts.

    Raises:
        FileNotFoundError: If the file does not exist at file_path.
        ValueError: If the file does not contain a JSON array.
    """
    try:
        with open(file_path, encoding="utf-8") as f:
            data = json.load(f)
    except FileNotFoundError:
        raise FileNotFoundError(
            f"Review file not found: {file_path}\n"
            "Run the appropriate scraper first to generate the JSON file."
        )
    if not isinstance(data, list):
        raise ValueError(f"Expected a JSON array in {file_path}, got {type(data)}")
    return data


# ---------------------------------------------------------------------------
# Main ingestion orchestrator
# ---------------------------------------------------------------------------


NORMALISERS = {
    "AppStore": normalise_appstore,
    "PlayStore": normalise_playstore,
    "Trustpilot": normalise_trustpilot,
}


def ingest_source(file_path: str, source: str, conn: sqlite3.Connection) -> int:
    """Insert the reviews in a JSON file that are not in the database yet.

    Args:
        file_path: Path to the source JSON file.
        source: A key of config.SOURCES.
        conn: An open SQLite connection.

    Returns:
        Number of reviews newly inserted in this run.
    """
    records = load_json_file(file_path)
    logger.info("Loaded %d %s records from %s", len(records), source, file_path)

    normalise = NORMALISERS[source]
    inserted = duplicates = malformed = 0
    for raw in records:
        try:
            normalised = normalise(raw)
            review_id = compute_review_id(source, raw)
            if review_exists(conn, normalised, review_id):
                duplicates += 1
                continue
            insert_review(conn, normalised, review_id)
            inserted += 1
        except Exception as exc:
            malformed += 1
            logger.warning("Skipping malformed record: %s — %r", exc, raw)

    conn.commit()
    logger.info("%s: inserted=%d  duplicates=%d  malformed=%d",
                source, inserted, duplicates, malformed)
    if records and malformed == len(records):
        raise ValueError(f"Every {source} record in {file_path} was malformed")
    return inserted


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------


def main() -> None:
    """Parse CLI arguments and run ingestion for a single source."""
    parser = argparse.ArgumentParser(
        description="Ingest app review JSON into the reviews.db SQLite database."
    )
    parser.add_argument("file_path", help="Path to the review JSON file")
    parser.add_argument(
        "source",
        choices=list(SOURCES),
        help="Source identifier matching the JSON schema",
    )
    args = parser.parse_args()

    conn = get_db_connection(DB_PATH)
    try:
        initialise_db(conn)
        count = ingest_source(args.file_path, args.source, conn)
        logger.info("Done — %d new reviews ingested.", count)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
