from datetime import date, datetime, timedelta, timezone

import pandas as pd
import pytest

import app_ratings
import competitor_view


@pytest.fixture
def stores(tmp_path, monkeypatch):
    """Two fake apps with one review today; returns the list of fetch start dates."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(app_ratings, "RATED_APPS", {
        "A": {"AppStore": "1"}, "B": {"PlayStore": "broken"}})
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    since_dates = []

    def rating(store, app_id):
        if app_id == "broken":
            raise RuntimeError("down")
        return 4.5, 100

    def appstore(country, app_id, since):
        since_dates.append(since)
        return [{"date": now, "rating": "4"}, {"date": now, "rating": "1"}]
    monkeypatch.setattr(app_ratings, "fetch_current_rating", rating)
    monkeypatch.setattr(app_ratings.rs, "fetch_appstore", appstore)
    return since_dates


def test_update_saves_good_apps_reports_bad_ones_and_can_rerun(stores):
    for _ in range(2):
        with pytest.raises(RuntimeError, match="B"):
            app_ratings.update_ratings()
    daily = pd.read_csv("data/app_ratings_daily.csv")
    weekly = pd.read_csv("data/app_ratings_weekly.csv")
    assert daily[["company", "avg_rating", "ratings"]].values.tolist() == [["A", 4.5, 100]]
    assert weekly[["company", "avg_rating", "reviews"]].values.tolist() == [["A", 2.5, 2]]
    backfill, refresh = stores
    assert refresh - backfill == timedelta(weeks=22)
    assert backfill.weekday() == 0


def test_weeks_run_monday_to_sunday(monkeypatch):
    posted = ["2026-12-20T23:59:59", "2026-12-21T00:00:00", "2026-12-27T23:59:59"]
    monkeypatch.setattr(app_ratings.rs, "fetch_playstore",
                        lambda *a: [{"at": p, "score": 5} for p in posted])
    weekly = app_ratings.fetch_weekly_ratings("PlayStore", "x", date(2026, 12, 14))
    assert weekly[["week", "reviews"]].values.tolist() == [["2026-12-14", 1], ["2026-12-21", 2]]


def test_merge_keeps_the_fuller_week():
    def week(reviews, avg):
        return pd.DataFrame([["2026-12-14", "A", "AppStore", avg, reviews]],
                            columns=app_ratings.WEEKLY_COLUMNS)
    assert app_ratings.merge_weekly(week(9, 3.0), week(2, 1.0))["avg_rating"].tolist() == [3.0]
    assert app_ratings.merge_weekly(week(9, 3.0), week(9, 4.0))["avg_rating"].tolist() == [4.0]


def test_stores_are_weighted_by_ratings():
    frame = pd.DataFrame({"week": 1, "company": "A", "store": ["AppStore", "PlayStore"],
                          "avg_rating": [5.0, 1.0], "reviews": [3, 1]})
    assert competitor_view.combine(frame, "week", "reviews", None)["avg_rating"].tolist() == [4.0]
    assert competitor_view.combine(frame, "week", "reviews", "PlayStore")["avg_rating"].tolist() == [1.0]


def snapshots(*rows):
    df = pd.DataFrame(rows, columns=["date", "store", "avg_rating", "ratings"])
    return df.assign(company="A", date=pd.to_datetime(df["date"]))


def new_ratings(*rows, store=None):
    gains = app_ratings.weekly_new_ratings(snapshots(*rows))
    result = competitor_view.combine_new(gains, store)
    return [(f"{w:%m-%d}", n, None if pd.isna(a) else round(a, 2))
            for w, n, a in result[["week", "ratings", "avg_rating"]].itertuples(index=False)]


def test_weekly_rating_is_recovered_from_snapshots():
    # 1000 ratings averaging 4.8, then 100 more averaging 2.0, then 50 averaging 5.0
    first = 4800 / 1000, 1000
    second = (4800 + 200) / 1100, 1100
    third = (5000 + 250) / 1150, 1150
    assert new_ratings(
        ("2026-12-29", "PlayStore", *first), ("2027-01-01", "PlayStore", *first),
        ("2027-01-03", "PlayStore", *second), ("2027-01-10", "PlayStore", *third),
    ) == [("12-28", 100, 2.0), ("01-04", 50, 5.0)]


def test_weekly_rating_is_left_out_when_unreliable():
    start = ("2026-12-29", "AppStore", 4.8, 1000)
    assert new_ratings(start) == [("12-28", 0, None)]  # first day
    assert new_ratings(start, ("2027-01-03", "AppStore", 4.8, 1005)) == [("12-28", 5, None)]
    assert new_ratings(start, ("2027-01-03", "AppStore", 4.8, 900))[0][2] is None  # ratings removed
    assert new_ratings(start, ("2027-01-15", "AppStore", 4.8, 1100)) == [("12-28", 0, None)]  # gap


def test_weekly_rating_needs_every_store():
    rows = [("2026-12-29", "AppStore", 4.0, 1000), ("2027-01-03", "AppStore", 4.0, 1100),
            ("2027-01-10", "AppStore", 4.0, 1200),
            ("2026-12-29", "PlayStore", 2.0, 1000), ("2027-01-03", "PlayStore", 2.0, 1100)]
    assert new_ratings(*rows) == [("12-28", 200, 3.0), ("01-04", 100, None)]
    assert new_ratings(*rows, store="AppStore")[1] == ("01-04", 100, 4.0)
