import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import anthropic
import httpx2
import pandas as pd
import pytest

import analyse
import db
import detect_anomalies
import ingest
import run_pipeline

ANSWER = {"topics": ["login"], "sentiment": "negative", "insight": "Cannot log in."}


@pytest.fixture
def conn(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    connection = db.get_db_connection("reviews.db")
    db.initialise_db(connection)
    yield connection
    connection.close()


def play(user="a", at="2026-07-02T12:00:00", content="Bad app"):
    return {"userName": user, "content": content, "score": 1, "at": at, "appVersion": None}


def ingest_rows(conn, rows, source="PlayStore"):
    with open("in.json", "w", encoding="utf-8") as f:
        json.dump(rows, f)
    return ingest.ingest_source("in.json", source, conn)


def analyse_all(conn, monkeypatch, reply=lambda prompt: json.dumps(ANSWER)):
    monkeypatch.setattr(analyse, "call_claude", lambda client, prompt: reply(prompt))
    return analyse.run_analysis(conn, None)


# --- ingest ---------------------------------------------------------------


def test_ingest_is_idempotent_and_accepts_late_reviews(conn):
    assert ingest_rows(conn, [play()]) == 1
    assert ingest_rows(conn, [play()]) == 0
    assert ingest_rows(conn, [play(), play("late", "2026-06-01T00:00:00")]) == 1


def test_ingest_recognises_same_review_in_another_timezone(conn):
    ingest_rows(conn, [play()])
    assert ingest_rows(conn, [play(at="2026-07-02T13:00:00")]) == 0
    assert ingest_rows(conn, [play(at="2026-08-02T13:00:00")]) == 1


def test_ingest_survives_one_bad_record_but_not_all(conn):
    assert ingest_rows(conn, [{}, play()]) == 1
    with pytest.raises(ValueError):
        ingest_rows(conn, [{}])


# --- analyse --------------------------------------------------------------


@pytest.mark.parametrize("text", [
    json.dumps(ANSWER),
    f"```json\n{json.dumps(ANSWER)}\n```",
    f'{{"topics": oops}} Correction: {json.dumps(ANSWER)}',
])
def test_parse_response(text):
    assert analyse.parse_claude_response(text) == ANSWER


def test_parse_response_filters_topics_and_rejects_bad_sentiment():
    assert analyse.parse_claude_response(json.dumps({**ANSWER, "topics": ["zzz"]}))["topics"] == ["other"]
    with pytest.raises(ValueError):
        analyse.parse_claude_response(json.dumps({**ANSWER, "sentiment": "angry"}))


def claude_client(requests, stop_reason="end_turn"):
    """A real SDK client whose HTTP layer returns a canned Haiku 5.5 style reply."""
    def handler(request):
        requests.append(json.loads(request.content))
        return httpx2.Response(200, json={
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-haiku-5-5",
            "content": [{"type": "thinking", "thinking": "", "signature": "x"},
                        {"type": "text", "text": "hi"}],
            "stop_reason": stop_reason, "stop_sequence": None,
            "usage": {"input_tokens": 1, "output_tokens": 1},
        })
    return anthropic.Anthropic(api_key="test", http_client=anthropic.DefaultHttpxClient(
        transport=httpx2.MockTransport(handler)))


def test_call_claude_request_and_thinking_block():
    requests = []
    assert analyse.call_claude(claude_client(requests), "x") == "hi"
    assert requests[0]["model"] == "claude-haiku-5-5"
    assert requests[0]["output_config"] == {"effort": "low"}


@pytest.mark.parametrize("stop_reason", ["refusal", "max_tokens"])
def test_call_claude_rejects_incomplete_answers(stop_reason):
    with pytest.raises(ValueError, match=stop_reason):
        analyse.call_claude(claude_client([], stop_reason), "x")


def test_failed_reviews_are_retried_next_run(conn, monkeypatch):
    ingest_rows(conn, [play(str(i), content=f"text {i}") for i in range(30)])
    reply = lambda prompt: "junk" if '"text 7"' in prompt else json.dumps(ANSWER)
    assert analyse_all(conn, monkeypatch, reply) == (29, 1)
    assert analyse_all(conn, monkeypatch) == (1, 0)


def test_invalid_api_key_aborts(conn, monkeypatch):
    ingest_rows(conn, [play()])

    def reply(prompt):
        response = httpx2.Response(401, request=httpx2.Request("POST", "https://example.com"))
        raise anthropic.AuthenticationError("bad key", response=response, body=None)
    with pytest.raises(anthropic.AuthenticationError):
        analyse_all(conn, monkeypatch, reply)


# --- anomalies ------------------------------------------------------------


def test_anomaly_needs_a_real_spike(conn, monkeypatch):
    def days_ago(n):
        return (datetime.now(timezone.utc) - timedelta(days=n)).strftime("%Y-%m-%dT%H:%M:%S")
    ingest_rows(conn, [play(f"old{i}", days_ago(10 + i)) for i in range(8)])  # 2 per week
    ingest_rows(conn, [play(f"new{i}", days_ago(1)) for i in range(4)])
    analyse_all(conn, monkeypatch)
    assert detect_anomalies.detect_anomalies_for_topic(conn, "login") == []
    ingest_rows(conn, [play(f"spike{i}", days_ago(2)) for i in range(6)])
    analyse_all(conn, monkeypatch)
    [anomaly] = detect_anomalies.detect_anomalies_for_topic(conn, "login")
    assert (anomaly["current_count"], anomaly["expected_avg"]) == (10, 2)


# --- publish --------------------------------------------------------------


def test_lost_database_is_rebuilt_from_csv(conn, monkeypatch):
    ingest_rows(conn, [play("None", content="line 1\nline 2"), play("NA")])
    analyse_all(conn, monkeypatch)
    assert run_pipeline.export_to_csv("reviews.db", "out.csv") == 2
    original = open("out.csv", "rb").read()

    run_pipeline.run_restore("new.db", "out.csv")
    run_pipeline.export_to_csv("new.db", "again.csv")
    assert open("again.csv", "rb").read() == original
    run_pipeline.run_restore("new.db", "out.csv")  # second run changes nothing
    assert run_pipeline.export_to_csv("new.db", "again.csv") == 2


def test_export_refuses_to_shrink_the_dataset(conn):
    pd.DataFrame({"review_id": ["a"]}).to_csv("out.csv", index=False)
    with pytest.raises(RuntimeError):
        run_pipeline.export_to_csv("reviews.db", "out.csv")


def test_git_publish_commits_only_the_csv(tmp_path, monkeypatch):
    def git(*args, cwd="work"):
        return subprocess.run(["git", *args], cwd=tmp_path / cwd, check=True,
                              capture_output=True, text=True).stdout
    git("init", "-q", "--bare", "-b", "main", "remote", cwd=".")
    git("init", "-q", "-b", "main", "work", cwd=".")
    git("config", "user.name", "t")
    git("config", "user.email", "t@example.com")
    git("remote", "add", "origin", "../remote")
    monkeypatch.chdir(tmp_path / "work")
    for name in ("data.csv", "staged.txt", "untracked.txt"):
        (tmp_path / "work" / name).write_text("1")
    git("add", "staged.txt")
    run_pipeline.git_commit_and_push("data.csv", "missing.csv")
    run_pipeline.git_commit_and_push("data.csv")  # nothing new: must not fail
    assert git("ls-tree", "--name-only", "main", cwd="remote").split() == ["data.csv"]
    assert git("rev-list", "--count", "main", cwd="remote").strip() == "1"


def test_failed_scraper_makes_the_run_fail_but_still_publishes(conn, monkeypatch):
    calls = []
    monkeypatch.setattr(sys, "argv", ["run_pipeline.py"])
    for name in ("run_ingest", "run_analysis", "run_anomaly_detection", "run_publish", "check_freshness"):
        monkeypatch.setattr(run_pipeline, name, lambda *a, name=name: calls.append((name, a)))

    monkeypatch.setattr(run_pipeline.app_ratings, "update_ratings", lambda: None)

    def scraper(source):
        if source == "AppStore":
            raise RuntimeError("blocked")
    monkeypatch.setattr(run_pipeline, "run_scraper", scraper)
    assert run_pipeline.main() == 1
    assert [a[1] for name, a in calls if name == "run_ingest"] == ["PlayStore"]
    assert "run_publish" in [name for name, _ in calls]


def test_stale_source_is_reported(conn):
    ingest_rows(conn, [play(at="2020-01-01T00:00:00")])
    with pytest.raises(RuntimeError, match="PlayStore"):
        run_pipeline.check_freshness("reviews.db")
