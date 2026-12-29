"""
run_pipeline.py — Orchestrates the full review intelligence pipeline.

Usage:
    python run_pipeline.py             # full run, publishes to GitHub
    python run_pipeline.py --no-push   # same, but leaves the CSV uncommitted

Daily sequence (run by .github/workflows/daily_pipeline.yml):
    0. Restore — adds any published reviews missing from reviews.db
    1. Scrape  — runs the scraper of every enabled source
    2. Ingest  — loads new reviews into reviews.db
    3. Analyse — sends unprocessed reviews to Claude Haiku
    4. Detect  — flags anomalous topic spikes
    5. Ratings — updates the app rating comparison with other energy companies
    6. Publish — exports DB to data/reviews_analysed.csv and git pushes to GitHub
                 so Streamlit Cloud picks up the latest data
    7. Check   — reports sources that have stopped producing reviews

A failure in one step does not stop the later ones, except that nothing is
published if the restore failed. The exit code is 1 if anything failed, so
GitHub Actions marks the run red.

Requires environment variable: ANTHROPIC_API_KEY
"""

import argparse
import glob
import logging
import os
import sqlite3
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import anthropic
import pandas as pd

import analyse
import app_ratings
import db
import detect_anomalies
import ingest
from config import (
    ANTHROPIC_API_KEY,
    CSV_EXPORT_PATH,
    DB_PATH,
    RATINGS_DAILY_CSV,
    RATINGS_WEEKLY_CSV,
    SOURCES,
    STALE_AFTER_DAYS,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helper
# ---------------------------------------------------------------------------


def find_latest_json(pattern: str) -> str:
    """Return the most recently modified JSON file matching a glob pattern.

    Args:
        pattern: A glob pattern, e.g. 'Reviews/UtilityCompany_AppStore_*.json'.

    Returns:
        Absolute path of the newest matching file.

    Raises:
        FileNotFoundError: If no files match the pattern.
    """
    matches = glob.glob(pattern)
    if not matches:
        raise FileNotFoundError(
            f"No files found matching '{pattern}'. Run the scraper first."
        )
    return max(matches, key=os.path.getmtime)


# ---------------------------------------------------------------------------
# Steps 0-4
# ---------------------------------------------------------------------------


def run_restore(db_path: str, csv_path: str) -> None:
    """Create the database if needed and add published reviews it is missing."""
    conn = db.get_db_connection(db_path)
    try:
        db.initialise_db(conn)
        db.restore_from_csv(conn, csv_path)
    finally:
        conn.close()


def run_scraper(source: str) -> None:
    """Run one scraper script. Raises RuntimeError if it fails."""
    script = SOURCES[source]["scraper"]
    logger.info("Running scraper: %s", script)
    result = subprocess.run(
        [sys.executable, script], capture_output=True, text=True, timeout=600
    )
    if result.returncode != 0:
        raise RuntimeError(f"{script} exited {result.returncode}: {result.stderr.strip()[-1000:]}")
    logger.info("%s completed. %s", script, result.stdout.strip())


def run_ingest(db_path: str, source: str) -> None:
    """Ingest the latest scraped file of one source."""
    conn = db.get_db_connection(db_path)
    try:
        ingest.ingest_source(find_latest_json(SOURCES[source]["glob"]), source, conn)
    finally:
        conn.close()


def run_analysis(db_path: str) -> None:
    """Send unprocessed reviews to Claude Haiku and write insights to the DB.

    Failed reviews are retried on the next run, so a few are tolerated.
    Raises RuntimeError when most of them fail.
    """
    if not ANTHROPIC_API_KEY:
        raise RuntimeError("ANTHROPIC_API_KEY is not set")

    conn = db.get_db_connection(db_path)
    try:
        client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)
        success, failure = analyse.run_analysis(conn, client)
    finally:
        conn.close()
    if failure > success:
        raise RuntimeError(f"{failure} of {success + failure} reviews could not be analysed")


def run_anomaly_detection(db_path: str) -> None:
    """Check for unusual topic volume spikes and write to anomaly_log."""
    conn = db.get_db_connection(db_path)
    try:
        detect_anomalies.run_detection(conn)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Step 6 — Publish
# ---------------------------------------------------------------------------


def export_to_csv(db_path: str, csv_path: str) -> int:
    """Export the joined raw_reviews + insights view to a CSV file.

    Only exports rows that have been analysed (is_processed = 1).
    Overwrites the existing CSV so Streamlit Cloud always reads the
    full up-to-date dataset.

    Args:
        db_path: Path to the SQLite database file.
        csv_path: Destination CSV path (e.g. 'data/reviews_analysed.csv').

    Returns:
        Number of rows written.

    Raises:
        RuntimeError: If the export would shrink the published dataset.
    """
    conn = sqlite3.connect(db_path)
    try:
        df = pd.read_sql_query(
            """
            SELECT
                r.review_id, r.source, r.author, r.rating, r.body,
                r.app_version, r.date_posted,
                i.topics, i.sentiment, i.insight
            FROM raw_reviews r
            JOIN insights i USING (review_id, source)
            WHERE r.is_processed = 1
            ORDER BY r.date_posted DESC
            """,
            conn,
        )
    finally:
        conn.close()

    if os.path.exists(csv_path):
        published = len(pd.read_csv(csv_path, usecols=["review_id"]))
        if len(df) < published:
            raise RuntimeError(f"Export has {len(df)} rows but {published} are published")

    Path(csv_path).parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(csv_path, index=False, lineterminator="\n")
    logger.info("Exported %d rows to %s", len(df), csv_path)
    return len(df)


def git_commit_and_push(*csv_paths: str) -> None:
    """Stage the updated CSV files, commit, and push to origin/main.

    This keeps the Streamlit Cloud deployment in sync — it reads the CSV
    since reviews.db is gitignored and never deployed.

    Args:
        csv_paths: Paths of the CSV files to commit. Missing files are skipped.
    """
    def git(*args: str) -> None:
        result = subprocess.run(["git", *args], capture_output=True, text=True)
        if result.returncode != 0:
            raise RuntimeError(
                f"git {args[0]} failed: {(result.stderr or result.stdout).strip()}"
            )
        logger.info("git %s: OK", args[0])

    paths = [path for path in csv_paths if os.path.exists(path)]
    git("add", *paths)
    if subprocess.run(["git", "diff", "--cached", "--quiet", "--", *paths]).returncode == 0:
        logger.info("No new data to commit.")
        return
    # The explicit paths keep anything else that is staged out of the commit
    git("commit", "-m", f"chore: daily review data refresh {date.today()}", "--", *paths)
    git("push", "origin", "main")


def run_publish(db_path: str, csv_path: str, push: bool = True) -> None:
    """Export DB to CSV and push to GitHub so Streamlit Cloud updates."""
    rows = export_to_csv(db_path, csv_path)
    if rows > 0 and push:
        git_commit_and_push(csv_path, RATINGS_DAILY_CSV, RATINGS_WEEKLY_CSV)


# ---------------------------------------------------------------------------
# Step 7 — Check freshness
# ---------------------------------------------------------------------------


def check_freshness(db_path: str) -> None:
    """Raise RuntimeError if an enabled source has no recent reviews."""
    cutoff = (datetime.now(timezone.utc) - timedelta(days=STALE_AFTER_DAYS)).isoformat()
    conn = db.get_db_connection(db_path)
    try:
        latest = dict(
            conn.execute("SELECT source, MAX(date_posted) FROM raw_reviews GROUP BY source")
            .fetchall()
        )
    finally:
        conn.close()
    stale = [
        f"{source} (latest: {latest.get(source, 'never')})"
        for source, cfg in SOURCES.items()
        if cfg["enabled"] and latest.get(source, "") < cutoff
    ]
    if stale:
        raise RuntimeError(f"No reviews in {STALE_AFTER_DAYS} days from: {', '.join(stale)}")


# ---------------------------------------------------------------------------
# Main orchestrator
# ---------------------------------------------------------------------------


def main() -> int:
    """Run the full daily pipeline. Returns the process exit code."""
    parser = argparse.ArgumentParser(description="Run the review intelligence pipeline.")
    parser.add_argument("--no-push", action="store_true",
                        help="export the CSV but do not commit or push it")
    args = parser.parse_args()

    failed: list[str] = []

    def step(name: str, func, *func_args) -> bool:
        logger.info("--- %s", name)
        try:
            func(*func_args)
            return True
        except Exception as exc:
            logger.error("%s failed: %s", name, exc)
            failed.append(name)
            return False

    logger.info("=== Review Intelligence Pipeline ===")
    restored = step("Restore", run_restore, DB_PATH, CSV_EXPORT_PATH)
    for source, cfg in SOURCES.items():
        if not cfg["enabled"]:
            logger.info("--- %s is disabled in config.py, skipping", source)
        elif step(f"Scrape {source}", run_scraper, source):
            step(f"Ingest {source}", run_ingest, DB_PATH, source)
    step("Analyse", run_analysis, DB_PATH)
    step("Detect anomalies", run_anomaly_detection, DB_PATH)
    step("Update app ratings", app_ratings.update_ratings)
    if restored:
        step("Publish", run_publish, DB_PATH, CSV_EXPORT_PATH, not args.no_push)
    step("Check freshness", check_freshness, DB_PATH)

    if failed:
        logger.error("=== Pipeline finished with failures: %s ===", ", ".join(failed))
        return 1
    logger.info("=== Pipeline complete ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
