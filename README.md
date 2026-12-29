# Utility Company Review Intelligence Pipeline

A Python pipeline that scrapes app reviews daily, analyses them with Claude Haiku,
detects unusual spikes in topic volume and publishes the results to a Streamlit dashboard.
GitHub Actions runs it every morning (`.github/workflows/daily_pipeline.yml`).

---

## Prerequisites

- Python 3.11 or newer
- SQLite 3.38 or newer (ships with Python 3.12+; required for `json_each()`)
- An Anthropic API key

---

## Installation

```bash
pip install -r requirements.txt
```

---

## Environment variables

| Variable | Required | Description |
|---|---|---|
| `ANTHROPIC_API_KEY` | Yes | Your Anthropic API key. Used by `analyse.py` and `run_pipeline.py`. |
| `SLACK_WEBHOOK_URL` | No | Slack incoming webhook URL. Sends detected anomalies to Slack. |

Set them before running:

```bash
export ANTHROPIC_API_KEY=sk-ant-...
export SLACK_WEBHOOK_URL=https://hooks.slack.com/...   # optional
```

---

## Running the full pipeline

```bash
python run_pipeline.py             # commits and pushes the updated CSV
python run_pipeline.py --no-push   # leaves the CSV uncommitted
```

Steps: restore missing reviews from the published CSV, scrape, ingest, analyse, detect
anomalies, update the app rating comparison, publish, then check that every source is still producing reviews.

A failed step does not stop the later ones, but the run exits with code 1, so GitHub
Actions marks it as failed.

## Dashboard and tests

```bash
streamlit run dashboard.py   # reads data/reviews_analysed.csv
pip install pytest && python -m pytest
```

## App ratings vs competitors

`app_ratings.py` runs daily and compares the apps in `config.RATED_APPS` using two measures:

- **All-time rating** (`data/app_ratings_daily.csv`): the store's average of all star ratings.
  Stores do not publish past values, so the history starts on the first run.
- **Weekly rating**: average of all new star ratings in a week, with or without a review. Stores
  do not list these, so it is worked out from the daily change in average and count.

`data/app_ratings_weekly.csv` holds the weekly average of written reviews only, backfilled for 26
weeks. It is shown separately, as unhappy users write more.

To add a company, add its two app IDs to `RATED_APPS`.

## Sources

Sources are switched on or off with `enabled` in `config.SOURCES`. **Trustpilot is
paused**: since 2026-04-21 it answers with a bot challenge (HTTP 403). Reviews collected
before then stay in the dataset.

---

## Running each step individually

### 1. Ingest

Load a review JSON file into `reviews.db`:

```bash
python ingest.py Reviews/UtilityCompany_AppStore_Reviews_2025-10-07_180days.json AppStore
python ingest.py Reviews/UtilityCompany_Playstore_Reviews_2025-10-07_180days.json PlayStore
```

Every review in the file is compared with the database and only new ones are added.

### 2. Analyse

Send unprocessed reviews to Claude Haiku and write insights:

```bash
python analyse.py
```

Each review is tagged with topics, a sentiment label, and a one-sentence summary.
Failed reviews stay unprocessed and are retried on the next run.

### 3. Detect anomalies

Check for unusual topic volume spikes in the last 7 days:

```bash
python detect_anomalies.py
```

Flags any topic with at least 8 reviews in the last 7 days and more than 2.5 times the
weekly average of the 4 weeks before.
Results are printed to the console and written to the `anomaly_log` table.

---

## Configuration

All tuneable constants live in `config.py`:

| Constant | Default | Description |
|---|---|---|
| `SOURCES` | App Store, Play Store | Scraper, file pattern and on/off switch per source |
| `STALE_AFTER_DAYS` | `21` | Report a source with no reviews newer than this |
| `BATCH_SIZE` | `25` | Reviews per progress batch |
| `MAX_WORKERS` | `5` | Reviews analysed in parallel |
| `ANOMALY_RATIO`, `ANOMALY_MIN_COUNT` | `2.5`, `8` | Spike thresholds |
| `MODEL_NAME` | `claude-haiku-5-5` | Claude model used for analysis and the dashboard summary |
| `MODEL_EFFORT` | `low` | How much the model thinks before answering |
| `DB_PATH` | `reviews.db` | SQLite database file path |
| `TOPICS` | `[login, billing, app_crash, ...]` | Fixed topic taxonomy for analysis |

---

## Database schema

`reviews.db` is a working copy, rebuilt from `data/reviews_analysed.csv` when missing. It has three tables:

**`raw_reviews`** — normalised reviews from all sources

| Column | Type | Notes |
|---|---|---|
| `id` | INTEGER | Auto-increment primary key |
| `source` | TEXT | `AppStore`, `PlayStore` or `Trustpilot` |
| `review_id` | TEXT | SHA-256 hash of author + date + content |
| `author` | TEXT | Reviewer name |
| `rating` | INTEGER | Star rating 1–5 |
| `body` | TEXT | Review text |
| `app_version` | TEXT | App version reviewed (nullable) |
| `date_posted` | TEXT | ISO 8601 datetime |
| `ingested_at` | TEXT | UTC datetime of ingestion |
| `is_processed` | INTEGER | `0` = unprocessed, `1` = analysed |

**`insights`** — Claude Haiku analysis results

| Column | Type | Notes |
|---|---|---|
| `review_id` | TEXT | FK to raw_reviews.review_id |
| `source` | TEXT | `AppStore`, `PlayStore` or `Trustpilot` |
| `topics` | TEXT | JSON array e.g. `["login","app_crash"]` |
| `sentiment` | TEXT | `positive`, `neutral`, or `negative` |
| `insight` | TEXT | One-sentence summary |
| `processed_at` | TEXT | UTC datetime of analysis |

**`anomaly_log`** — append-only log of detected anomalies
