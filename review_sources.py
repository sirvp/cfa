"""
review_sources.py — Shared fetching and saving logic for the store scrapers.

The CSV and JSON scraper scripts are thin wrappers around these functions, so
both variants always return the same reviews and only differ in output format.
"""

import csv
import glob
import json
import os
import warnings
from datetime import datetime, timedelta, timezone

import requests
from bs4 import BeautifulSoup, XMLParsedAsHTMLWarning
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# html.parser is used on purpose: review IDs are hashes of the parsed text, so
# switching parser could change the text and re-import every review as new.
warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)

OUTPUT_DIR = "Reviews"
REQUEST_TIMEOUT = 30  # seconds
APPSTORE_MAX_PAGES = 10  # Apple serves at most 10 pages x 50 reviews

APPSTORE_FIELDS = ["username", "content", "rating", "date", "version", "source"]
PLAYSTORE_FIELDS = ["userName", "content", "score", "at", "appVersion", "Source"]


def window_start(period: int) -> datetime:
    """Return the naive UTC datetime `period` days ago."""
    return datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=period)


def make_session() -> requests.Session:
    """Return a requests session that retries transient failures."""
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504))
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


# ---------------------------------------------------------------------------
# App Store
# ---------------------------------------------------------------------------


def parse_appstore_page(xml: str) -> list[dict]:
    """Parse one page of Apple's customer review RSS feed."""
    reviews = []
    for entry in BeautifulSoup(xml, "html.parser").find_all("entry"):
        rating = entry.find("im:rating")
        if rating is None:
            continue  # app metadata entry, not a review
        content = entry.find("content")
        version = entry.find("im:version")
        posted = datetime.fromisoformat(entry.find("updated").text)
        reviews.append({
            "username": entry.find("author").find("name").text,
            "content": content.text if content else "",
            "rating": rating.text,
            # The feed's own clock time is kept as is: it is part of the review ID.
            "date": posted.replace(tzinfo=None).isoformat(),
            "version": version.text if version else "",
            "source": "AppStore",
        })
    return reviews


def fetch_appstore(country: str, app_id: str, since: datetime, session=None) -> list[dict]:
    """Fetch App Store reviews posted since `since`, newest first.

    Apple sometimes serves an empty page in the middle of the feed, so an empty
    page is skipped rather than treated as the end.

    Raises:
        RuntimeError: If the whole feed comes back empty.
    """
    session = session or make_session()
    since_iso = since.isoformat()
    fetched = []
    for page in range(1, APPSTORE_MAX_PAGES + 1):
        response = session.get(
            f"https://itunes.apple.com/{country}/rss/customerreviews/"
            f"page={page}/id={app_id}/sortBy=mostRecent/xml",
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        page_reviews = parse_appstore_page(response.text)
        fetched.extend(page_reviews)
        if page_reviews and min(r["date"] for r in page_reviews) < since_iso:
            break  # covered the whole window
    if not fetched:
        raise RuntimeError("App Store feed returned no reviews on any page")
    return [r for r in fetched if r["date"] >= since_iso]


def merge_reviews(existing: list[dict], new: list[dict], since: datetime) -> list[dict]:
    """Merge by (username, date), drop reviews before `since`, sort newest first."""
    merged = {(r["username"], r["date"]): r for r in [*existing, *new]}
    kept = [r for r in merged.values() if r["date"] >= since.isoformat()]
    return sorted(kept, key=lambda r: r["date"], reverse=True)


# ---------------------------------------------------------------------------
# Play Store
# ---------------------------------------------------------------------------


def fetch_playstore(app_id: str, lang: str, country: str, since: datetime,
                    batch_size: int = 200) -> list[dict]:
    """Fetch every Play Store review posted since `since`, newest first.

    Raises:
        RuntimeError: If the Play Store returns nothing at all.
    """
    from google_play_scraper import Sort, reviews as get_reviews

    fetched, token = [], None
    while True:
        batch, token = get_reviews(
            app_id, lang=lang, country=country, sort=Sort.NEWEST,
            count=batch_size, continuation_token=token,
        )
        # google-play-scraper returns naive datetimes in the machine's timezone.
        # Convert to UTC so a review gets the same ID wherever this runs.
        posted = [r["at"].astimezone(timezone.utc).replace(tzinfo=None) for r in batch]
        fetched.extend(
            {
                "userName": r["userName"],
                "content": r["content"] or "",
                "score": r["score"],
                "at": at.strftime("%Y-%m-%dT%H:%M:%S"),
                "appVersion": r["appVersion"],
                "Source": "PlayStore",
            }
            for r, at in zip(batch, posted)
        )
        if not batch or token is None or min(posted) < since:
            break
    if not fetched:
        raise RuntimeError("Play Store returned no reviews")
    return [r for r in fetched if r["at"] >= since.isoformat()]


# ---------------------------------------------------------------------------
# Files
# ---------------------------------------------------------------------------


def load_latest(store: str, ext: str) -> list[dict]:
    """Load the newest existing output file for a store, or [] if there is none."""
    files = sorted(glob.glob(f"{OUTPUT_DIR}/UtilityCompany_{store}_Reviews_*days.{ext}"))
    if not files:
        return []
    with open(files[-1], newline="", encoding="utf-8") as f:
        return json.load(f) if ext == "json" else list(csv.DictReader(f))


def save_reviews(reviews: list[dict], store: str, since: datetime, period: int,
                 ext: str, fields: list[str] | None = None) -> str:
    """Write reviews to Reviews/ as "json" or "csv" and return the path."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    path = f"{OUTPUT_DIR}/UtilityCompany_{store}_Reviews_{since:%Y-%m-%d}_{period}days.{ext}"
    with open(path, "w", newline="", encoding="utf-8") as f:
        if ext == "json":
            json.dump(reviews, f, ensure_ascii=False, indent=2)
        else:
            writer = csv.DictWriter(f, fieldnames=fields)
            writer.writeheader()
            writer.writerows(reviews)
    print(f"Reviews saved to {path} ({len(reviews)} reviews)")
    return path
