"""
app_ratings.py — Track app ratings of energy companies in both app stores.

Usage:
    python app_ratings.py

Updates two CSV files that the dashboard reads:

- data/app_ratings_daily.csv   the all-time average and number of ratings shown in the
                               store today. Covers every star rating, with or without a
                               written review. The stores do not publish past values, so
                               this history grows by one day per run. weekly_new_ratings()
                               works out the rating of each week from it.
- data/app_ratings_weekly.csv  average stars of the written reviews only, per week
                               (Monday to Sunday, UTC). Backfilled for
                               RATINGS_BACKFILL_WEEKS the first time an app is seen.

The companies are listed in config.RATED_APPS.
"""

import logging
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import pandas as pd

import review_sources as rs
from config import (
    RATED_APPS,
    RATINGS_BACKFILL_WEEKS,
    RATINGS_DAILY_CSV,
    RATINGS_REFRESH_WEEKS,
    RATINGS_WEEKLY_CSV,
)

logger = logging.getLogger(__name__)

DAILY_COLUMNS = ["date", "company", "store", "avg_rating", "ratings"]
WEEKLY_COLUMNS = ["week", "company", "store", "avg_rating", "reviews"]


def week_start(dates: pd.Series) -> pd.Series:
    """Return the Monday of each date."""
    return dates.dt.to_period("W").dt.start_time


def weekly_new_ratings(daily: pd.DataFrame) -> pd.DataFrame:
    """Work out how many ratings, and stars in total, each app gained per week.

    average x count is the total number of stars an app ever received, so the
    difference between two snapshots is what the ratings in between added up to.
    Each week is compared with the last snapshot of the week before, and the very
    first week with the first snapshot. A week after a gap is left out.

    Args:
        daily: Rows of app_ratings_daily.csv with `date` parsed.

    Returns:
        Columns week, company, store, ratings (new ones) and stars.
    """
    daily = daily.assign(week=week_start(daily["date"]), stars=daily["avg_rating"] * daily["ratings"])
    rows = []
    for (company, store), snapshots in daily.sort_values("date").groupby(["company", "store"]):
        before, week_before = snapshots.iloc[0], None
        for week, in_week in snapshots.groupby("week"):
            last = in_week.iloc[-1]
            if week_before is None or week - week_before == pd.Timedelta(weeks=1):
                rows.append([week, company, store, last["ratings"] - before["ratings"],
                             last["stars"] - before["stars"]])
            before, week_before = last, week
    return pd.DataFrame(rows, columns=["week", "company", "store", "ratings", "stars"])


def fetch_current_rating(store: str, app_id: str) -> tuple[float, int]:
    """Return (all-time average, number of ratings) shown in the UK store."""
    if store == "AppStore":
        response = rs.make_session().get(
            "https://itunes.apple.com/lookup",
            params={"id": app_id, "country": "gb"},
            timeout=rs.REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        results = response.json()["results"]
        if not results:
            raise RuntimeError(f"App {app_id} not found in the App Store")
        return results[0]["averageUserRating"], results[0]["userRatingCount"]

    from google_play_scraper import app

    details = app(app_id, lang="en", country="gb")
    if details["score"] is None:
        raise RuntimeError(f"Google Play shows no rating for {app_id}")
    return details["score"], details["ratings"]


def fetch_weekly_ratings(store: str, app_id: str, first_week: date) -> pd.DataFrame:
    """Return week, avg_rating and reviews for each week since `first_week`."""
    since = datetime.combine(first_week, datetime.min.time())
    if store == "AppStore":
        reviews = [(r["date"], r["rating"]) for r in rs.fetch_appstore("gb", app_id, since)]
    else:
        reviews = [(r["at"], r["score"])
                   for r in rs.fetch_playstore(app_id, "en", "gb", since)]
    df = pd.DataFrame(reviews, columns=["posted", "stars"])
    posted = pd.to_datetime(df["posted"])
    df["week"] = week_start(posted).dt.strftime("%Y-%m-%d")
    df["stars"] = df["stars"].astype(int)
    weekly = df.groupby("week")["stars"].agg(avg_rating="mean", reviews="count")
    return weekly.round({"avg_rating": 4}).reset_index()


def merge_weekly(old: pd.DataFrame, new: pd.DataFrame) -> pd.DataFrame:
    """Combine old and new weeks, keeping the version based on more reviews.

    Apple sometimes leaves a page out of its feed, so a later fetch can hold
    fewer reviews for a week than an earlier one. On a tie the new one wins.
    """
    combined = pd.concat([old, new], ignore_index=True)
    combined = combined.sort_values("reviews", kind="stable")
    combined = combined.drop_duplicates(["week", "company", "store"], keep="last")
    return combined.sort_values(["week", "company", "store"])[WEEKLY_COLUMNS]


def read_csv(path: str, columns: list[str]) -> pd.DataFrame:
    """Read a ratings CSV, or return an empty frame if it does not exist yet."""
    return pd.read_csv(path) if os.path.exists(path) else pd.DataFrame(columns=columns)


def write_csv(df: pd.DataFrame, path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    df.to_csv(path, index=False, lineterminator="\n")


def update_ratings() -> None:
    """Fetch every app and update both CSV files.

    One failing app does not stop the others: their results are saved first.

    Raises:
        RuntimeError: If any app could not be fetched.
    """
    today = datetime.now(timezone.utc).date()
    this_week = today - timedelta(days=today.weekday())
    daily = read_csv(RATINGS_DAILY_CSV, DAILY_COLUMNS)
    weekly = read_csv(RATINGS_WEEKLY_CSV, WEEKLY_COLUMNS)
    known = set(zip(weekly["company"], weekly["store"]))

    def fetch(company: str, store: str, app_id: str):
        weeks = RATINGS_REFRESH_WEEKS if (company, store) in known else RATINGS_BACKFILL_WEEKS
        average, count = fetch_current_rating(store, app_id)
        history = fetch_weekly_ratings(store, app_id, this_week - timedelta(weeks=weeks))
        return (
            [today.isoformat(), company, store, average, count],
            history.assign(company=company, store=store),
        )

    snapshots, histories, failures = [], [], []
    with ThreadPoolExecutor(4) as pool:
        jobs = [
            (company, store, pool.submit(fetch, company, store, app_id))
            for company, stores in RATED_APPS.items()
            for store, app_id in stores.items()
        ]
        for company, store, job in jobs:
            try:
                snapshot, history = job.result()
                snapshots.append(snapshot)
                histories.append(history)
            except Exception as exc:
                logger.error("Ratings of %s (%s) failed: %s", company, store, exc)
                failures.append(f"{company} ({store})")

    if snapshots:
        daily = pd.concat([daily, pd.DataFrame(snapshots, columns=DAILY_COLUMNS)])
        daily = daily.drop_duplicates(["date", "company", "store"], keep="last")
        # Never round these averages: weekly_new_ratings() multiplies them by the count
        write_csv(daily.sort_values(["date", "company", "store"]), RATINGS_DAILY_CSV)
        write_csv(merge_weekly(weekly, pd.concat(histories)), RATINGS_WEEKLY_CSV)
    logger.info("Updated ratings of %d apps", len(snapshots))
    if failures:
        raise RuntimeError(f"No ratings for {', '.join(failures)}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    update_ratings()
