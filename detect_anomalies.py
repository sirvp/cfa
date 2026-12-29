"""
detect_anomalies.py — Detect unusual spikes in review topic volume.

Usage:
    python detect_anomalies.py

For each topic and source, compares the number of reviews posted in the last
7 days with the weekly average of the 4 weeks before that (thresholds are in
config.py). Anomalies are printed, written to the anomaly_log table and, when
SLACK_WEBHOOK_URL is set, sent to Slack.

SQLite's json_each() function (available since SQLite 3.38) is used to
unnest the topics JSON array stored in the insights table.
"""

import logging
import sqlite3
from datetime import datetime, timezone

import requests

from config import ANOMALY_MIN_COUNT, ANOMALY_RATIO, DB_PATH, SLACK_WEBHOOK_URL, TOPICS
from db import get_db_connection, initialise_db

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Volume queries
# ---------------------------------------------------------------------------


def get_topic_volumes(conn: sqlite3.Connection, topic: str) -> dict[str, tuple[int, float]]:
    """Return {source: (last-7-day count, prior 4-week weekly average)} for a topic.

    Uses the date a review was posted, not the date it was analysed: the pipeline
    runs once a day, so analysis times say nothing about customer behaviour.
    """
    rows = conn.execute(
        """
        SELECT r.source,
               SUM(r.date_posted >= strftime('%Y-%m-%dT%H:%M:%S', 'now', '-7 days')) AS current,
               SUM(r.date_posted <  strftime('%Y-%m-%dT%H:%M:%S', 'now', '-7 days')) / 4.0 AS weekly_avg
        FROM raw_reviews r
        JOIN insights i USING (review_id, source), json_each(i.topics) je
        WHERE je.value = ?
          AND r.date_posted >= strftime('%Y-%m-%dT%H:%M:%S', 'now', '-35 days')
        GROUP BY r.source
        """,
        (topic,),
    ).fetchall()
    return {row["source"]: (row["current"], row["weekly_avg"]) for row in rows}


# ---------------------------------------------------------------------------
# Anomaly detection logic
# ---------------------------------------------------------------------------


def detect_anomalies_for_topic(conn: sqlite3.Connection, topic: str) -> list[dict]:
    """Return one anomaly dict per source where the topic is spiking.

    Sources with no reviews on the topic in the prior 4 weeks are skipped, as
    there is no baseline to compare with.
    """
    detected_at = datetime.now(timezone.utc).isoformat()
    return [
        {
            "topic": topic,
            "source": source,
            "current_count": current,
            "expected_avg": average,
            "detected_at": detected_at,
        }
        for source, (current, average) in get_topic_volumes(conn, topic).items()
        if average > 0 and current >= ANOMALY_MIN_COUNT and current > ANOMALY_RATIO * average
    ]


# ---------------------------------------------------------------------------
# Persistence + alerting
# ---------------------------------------------------------------------------


def write_anomaly(conn: sqlite3.Connection, anomaly: dict) -> None:
    """Append an anomaly record to the anomaly_log table.

    The log is append-only — no deduplication is applied, so each detection
    run can record its own snapshot.

    Args:
        conn: An open SQLite connection.
        anomaly: Dict with keys: topic, source, current_count, expected_avg, detected_at.
    """
    conn.execute(
        """
        INSERT INTO anomaly_log
            (topic, source, current_count, expected_avg, detected_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            anomaly["topic"],
            anomaly["source"],
            anomaly["current_count"],
            anomaly["expected_avg"],
            anomaly["detected_at"],
        ),
    )


def send_alert(anomaly: dict) -> None:
    """Post an anomaly to Slack if SLACK_WEBHOOK_URL is set. Never raises."""
    if not SLACK_WEBHOOK_URL:
        return
    text = (
        f":rotating_light: *Review anomaly detected*\n"
        f"Topic: `{anomaly['topic']}`  |  Source: {anomaly['source']}\n"
        f"Last 7 days: {anomaly['current_count']}  |  "
        f"Usual week: {anomaly['expected_avg']:.1f}"
    )
    try:
        requests.post(SLACK_WEBHOOK_URL, json={"text": text}, timeout=5).raise_for_status()
    except requests.RequestException as exc:
        # The exception text can contain the webhook URL, which is a secret.
        logger.error("Slack alert failed: %s", type(exc).__name__)


def print_anomaly(anomaly: dict) -> None:
    """Print a formatted anomaly report to the console.

    Args:
        anomaly: Dict with keys: topic, source, current_count, expected_avg, detected_at.
    """
    ratio = anomaly["current_count"] / anomaly["expected_avg"]
    print(
        f"\nANOMALY DETECTED\n"
        f"  Topic:         {anomaly['topic']}\n"
        f"  Source:        {anomaly['source']}\n"
        f"  Last 7 days:   {anomaly['current_count']}\n"
        f"  Expected avg:  {anomaly['expected_avg']:.1f} per week (prior 4 weeks)\n"
        f"  Ratio:         {ratio:.1f}x\n"
        f"  Detected at:   {anomaly['detected_at']}"
    )


# ---------------------------------------------------------------------------
# Top-level detection runner
# ---------------------------------------------------------------------------


def run_detection(conn: sqlite3.Connection) -> None:
    """Run anomaly detection across all configured topics.

    For each topic in config.TOPICS: detect anomalies, print them to the
    console, write them to anomaly_log, and call send_alert().

    Args:
        conn: An open SQLite connection.
    """
    total_anomalies = 0

    for topic in TOPICS:
        anomalies = detect_anomalies_for_topic(conn, topic)
        for anomaly in anomalies:
            print_anomaly(anomaly)
            write_anomaly(conn, anomaly)
            send_alert(anomaly)
            total_anomalies += 1

    conn.commit()

    if total_anomalies == 0:
        logger.info("No anomalies detected.")
    else:
        logger.info("Anomaly detection complete — %d anomalies flagged.", total_anomalies)


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------


def main() -> None:
    """Open the database and run anomaly detection."""
    conn = get_db_connection(DB_PATH)
    try:
        initialise_db(conn)
        run_detection(conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
