import json
from types import SimpleNamespace

import anthropic
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

SUMMARY = {
    "snapshot": "<img src=x onerror=alert(1)>", "vs_prior": "", "key_change": "", "recommendation": "",
    "top_issues": [{"topic": "Login", "count": 3, "detail": "x"}],
}


@pytest.fixture(autouse=True)
def api(monkeypatch):
    """Replace the Claude client; returns the list of prompts sent."""
    prompts = []

    def create(**kwargs):
        prompts.append(kwargs["messages"][0]["content"])
        if api_down:
            raise RuntimeError("down")
        return SimpleNamespace(content=[SimpleNamespace(type="text", text=json.dumps(SUMMARY))])

    api_down = []
    prompts_api = SimpleNamespace(prompts=prompts, go_down=lambda: api_down.append(1))
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test")
    monkeypatch.setattr(anthropic, "Anthropic",
                        lambda **kwargs: SimpleNamespace(messages=SimpleNamespace(create=create)))
    st.cache_data.clear()
    return prompts_api


def run():
    app = AppTest.from_file("../dashboard.py", default_timeout=60).run()
    assert not app.exception
    return app


def test_renders_escapes_and_caches_the_summary(api):
    app = run()
    html = " ".join(m.value for m in app.markdown)
    assert "&lt;img" in html and "<img" not in html
    run()  # a second visitor
    assert len(api.prompts) == 1


def test_filters_apply(api):
    app = run()
    dates = app.sidebar.date_input[0]
    dates.set_value((dates.min, dates.max)).run()  # all data, so there are matches
    app.sidebar.selectbox[0].select("1").run()
    app.sidebar.multiselect[0].select("login").run()
    assert not app.exception
    assert app.metric[1].value.startswith("1.00")


def test_api_failure_keeps_the_dashboard_up(api):
    api.go_down()
    app = run()
    assert "unavailable" in app.warning[0].value
    assert app.metric[0].label == "Total Reviews"


def test_competitor_view(api):
    app = run()
    app.sidebar.radio[0].set_value("App ratings vs competitors").run()
    assert not app.exception
    assert app.metric[0].label == "All-time rating" and " of " in app.metric[0].delta
    assert not api.prompts[1:]  # no AI summary is generated for this view
    for store in ("App Store", "Google Play"):
        app.main.button_group[0].set_value(store).run()
        assert not app.exception
