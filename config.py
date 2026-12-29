"""
config.py — Central configuration for the review intelligence pipeline.

All scripts import constants from here; nothing is hardcoded across files.
"""

import os

# ---------------------------------------------------------------------------
# AI model
# ---------------------------------------------------------------------------
MODEL_NAME = "claude-haiku-5-5"
MODEL_EFFORT = "low"  # how much the model thinks: low, medium, high

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
DB_PATH = "reviews.db"

# ---------------------------------------------------------------------------
# Review sources. Each scraper writes a JSON file matching its glob; the pipeline
# ingests the most recently modified match.
# ---------------------------------------------------------------------------
SOURCES = {
    "AppStore": {
        "scraper": "AppStoreScraper_JSON.py",
        "glob": "Reviews/UtilityCompany_AppStore_Reviews_*.json",
        "enabled": True,
    },
    "PlayStore": {
        "scraper": "PlayStoreScraper_JSON.py",
        "glob": "Reviews/UtilityCompany_Playstore_Reviews_*.json",
        "enabled": True,
    },
    # Paused: since 2026-04-21 Trustpilot answers with a bot challenge (HTTP 403),
    # and its robots.txt disallows the filtered URLs the scraper uses. Reviews
    # collected before then stay in the dataset.
    "Trustpilot": {
        "scraper": "TrustpilotScraper_JSON.py",
        "glob": "Reviews/UtilityCompany_Trustpilot_Reviews_*.json",
        "enabled": False,
    },
}

# A source with no review newer than this is reported as stale
STALE_AFTER_DAYS = 21

# Path where the dashboard CSV is written and committed for Streamlit Cloud
CSV_EXPORT_PATH = "data/reviews_analysed.csv"

# ---------------------------------------------------------------------------
# App rating comparison (app_ratings.py). To add a company, add its App Store ID
# and Google Play package name here; its history is backfilled on the next run.
# ---------------------------------------------------------------------------
OWN_COMPANY = "ScottishPower"
RATED_APPS = {
    "ScottishPower": {"AppStore": "562202559", "PlayStore": "uk.co.scottishpower"},
    "Octopus Energy": {"AppStore": "1093452209", "PlayStore": "energy.octopus.octopusenergy.android"},
    "British Gas": {"AppStore": "6444313203", "PlayStore": "uk.co.britishgas.bgmobilenep"},
    "E.ON Next": {"AppStore": "1579039631", "PlayStore": "com.eonnextmobile.app"},
    "Fuse Energy": {"AppStore": "1618056244", "PlayStore": "com.fuseenergy"},
    "EDF": {"AppStore": "404849554", "PlayStore": "com.edf.mobile"},
}
RATINGS_DAILY_CSV = "data/app_ratings_daily.csv"
RATINGS_WEEKLY_CSV = "data/app_ratings_weekly.csv"
RATINGS_BACKFILL_WEEKS = 26  # history fetched the first time an app is seen
RATINGS_REFRESH_WEEKS = 4    # recent weeks re-read daily, as some reviews appear late

# ---------------------------------------------------------------------------
# Analysis
# ---------------------------------------------------------------------------
BATCH_SIZE = 25
MAX_WORKERS = 5  # reviews analysed in parallel within a batch

TOPICS = [
    "login",
    "billing",
    "app_crash",
    "smart_meter",
    "customer_service",
    "outage",
    "account",
    "other",
]

# ---------------------------------------------------------------------------
# Anomaly detection: flag a topic when its reviews in the last 7 days exceed
# ANOMALY_RATIO x the weekly average of the preceding 4 weeks.
# ---------------------------------------------------------------------------
ANOMALY_RATIO = 2.5
ANOMALY_MIN_COUNT = 8  # ignore spikes smaller than this many reviews

# ---------------------------------------------------------------------------
# External integrations (read from environment at import time)
# ---------------------------------------------------------------------------
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "")
