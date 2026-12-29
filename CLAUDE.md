# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

Scrapes app reviews for the utility company, analyses them with Claude Haiku and publishes
them to a Streamlit dashboard. See README.md for the pipeline.

- `run_pipeline.py` — daily orchestrator, run by GitHub Actions; `--no-push` for local testing
- `review_sources.py` — all App Store / Play Store fetching logic
- `app_ratings.py`, `competitor_view.py` — app rating comparison: data collection and dashboard view
- `db.py` — SQLite schema, and restore from the published CSV
- `data/reviews_analysed.csv` — the source of truth; `reviews.db` is only a rebuildable cache

Tests: `python -m pytest`

## Running the scripts

```bash
python AppStoreScraper.py       # CSV output
python AppStoreScraper_JSON.py  # JSON output

python PlayStoreScraper.py       # CSV output
python PlayStoreScraper_JSON.py  # JSON output
```

The `Reviews/` directory is created automatically by the scripts if it does not exist.

## Dependencies

- `requests`, `beautifulsoup4` — for App Store scraping
- `google-play-scraper` — for Play Store scraping
- `pandas` — used by the pipeline and dashboard

## Key parameters (top of each script)

| Parameter | Description |
|-----------|-------------|
| `country` / `lang` / `region` | Store region (App Store uses `"gb"`, Play Store uses `"uk"`) |
| `app_id` | `"562202559"` (App Store) / `"uk.co.scottishpower"` (Play Store) |
| `period` | Days of history to include (default: 180) |

## Script pairs

The CSV and JSON scraper scripts only hold parameters and pick the output format. Change
scraping logic, filtering or fields in `review_sources.py`; change a parameter in both variants.

## Review IDs

`ingest.compute_review_id` hashes author + date + text. Changing how the scrapers parse or
format any of those gives existing reviews new IDs, so check against the CSV first.
