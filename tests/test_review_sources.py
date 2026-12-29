from datetime import datetime, timezone
from types import SimpleNamespace

import google_play_scraper
import pytest

import review_sources as rs

SINCE = datetime(2026, 1, 1)


def entry(user, date):
    return (f"<entry><updated>{date}T10:00:00-07:00</updated><im:rating>5</im:rating>"
            f"<author><name>{user}</name></author><content>Good</content></entry>")


class FakeSession:
    def __init__(self, pages):
        self.pages, self.calls = pages, 0

    def get(self, url, timeout):
        self.calls += 1
        xml = self.pages[self.calls - 1] if self.calls <= len(self.pages) else ""
        return SimpleNamespace(text=f"<feed>{xml}</feed>", raise_for_status=lambda: None)


def fetch(pages):
    session = FakeSession(pages)
    return [r["username"] for r in rs.fetch_appstore("gb", "1", SINCE, session)], session


def test_appstore_keeps_first_review_and_skips_app_metadata():
    users, _ = fetch(["<entry><title>The app</title></entry>" + entry("a", "2026-03-01")])
    assert users == ["a"]


def test_appstore_empty_page_does_not_end_the_feed():
    users, _ = fetch([entry("a", "2026-03-01"), "", entry("b", "2026-02-01")])
    assert users == ["a", "b"]


def test_appstore_stops_once_window_is_covered():
    users, session = fetch([entry("a", "2026-03-01") + entry("old", "2025-12-01"), entry("x", "2025-11-01")])
    assert users == ["a"] and session.calls == 1


def test_appstore_empty_feed_is_an_error():
    with pytest.raises(RuntimeError):
        fetch([])


def test_merge_deduplicates_and_drops_old():
    def review(user, date):
        return {"username": user, "date": date}
    merged = rs.merge_reviews(
        [review("a", "2026-02-01T00:00:00"), review("old", "2025-01-01T00:00:00")],
        [review("a", "2026-02-01T00:00:00"), review("b", "2026-03-01T00:00:00")], SINCE)
    assert [r["username"] for r in merged] == ["b", "a"]


def test_playstore_paginates_and_stores_utc(monkeypatch):
    def review(user, moment):
        local = moment.astimezone().replace(tzinfo=None)  # what the library returns
        return {"userName": user, "content": None, "score": 1, "at": local, "appVersion": None}
    batches = [
        ([review("a", datetime(2026, 7, 2, 12, tzinfo=timezone.utc))], "token"),
        ([review("b", datetime(2026, 2, 2, 12, tzinfo=timezone.utc)),
          review("old", datetime(2025, 2, 2, 12, tzinfo=timezone.utc))], "token"),
    ]
    monkeypatch.setattr(google_play_scraper, "reviews", lambda *a, **k: batches.pop(0))
    result = rs.fetch_playstore("app", "en", "uk", SINCE)
    assert [(r["userName"], r["at"]) for r in result] == [
        ("a", "2026-07-02T12:00:00"), ("b", "2026-02-02T12:00:00")]
    assert result[0]["content"] == ""


def test_csv_and_json_round_trip(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    review = dict.fromkeys(rs.APPSTORE_FIELDS, "x\ny")
    for ext in ("csv", "json"):
        rs.save_reviews([review], "AppStore", SINCE, 180, ext, rs.APPSTORE_FIELDS)
        assert rs.load_latest("AppStore", ext) == [review]
