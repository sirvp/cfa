"""
dashboard.py — Streamlit dashboard for utility company review insights.

Run with:
    streamlit run dashboard.py
"""

import base64
import json
import os
import re
from collections import Counter
from datetime import timedelta
from html import escape

import anthropic
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import competitor_view
from config import CSV_EXPORT_PATH, MODEL_EFFORT, MODEL_NAME, STALE_AFTER_DAYS, TOPICS

# ---------------------------------------------------------------------------
# Page config
# ---------------------------------------------------------------------------

st.set_page_config(
    page_title="Utility Company App Reviews",
    page_icon="⚡",
    layout="wide",
)

# Brand colours and font are set via .streamlit/config.toml
# primaryColor=#486a14  backgroundColor=#ffffff  secondaryBackgroundColor=#eff3e8  textColor=#2d2d2d

# ---------------------------------------------------------------------------
# Data loading
# ---------------------------------------------------------------------------


@st.cache_data(ttl=60)
def load_data():
    # Always the published CSV: a local reviews.db can be months out of date
    reviews = pd.read_csv(CSV_EXPORT_PATH, keep_default_na=False, na_values={"rating": [""]})
    reviews["date_posted"] = pd.to_datetime(reviews["date_posted"])
    reviews["date"] = reviews["date_posted"].dt.date
    reviews["week"] = reviews["date_posted"].dt.to_period("W").dt.start_time
    reviews["topics_list"] = reviews["topics"].apply(
        lambda t: json.loads(t) if t else ["other"]
    )
    return reviews


# Pill-button CSS — colour selected pill with the brand green
st.markdown(
    """
    <style>
    /* Selected pill */
    div[data-testid="stButtonGroup"] button[aria-checked="true"] {
        background-color: #486a14 !important;
        color: #ffffff !important;
        border-color: #486a14 !important;
        font-weight: 600;
    }
    /* Unselected pill */
    div[data-testid="stButtonGroup"] button[aria-checked="false"] {
        background-color: #ffffff;
        color: #2d2d2d;
        border-color: #d1d5db;
    }
    div[data-testid="stButtonGroup"] button[aria-checked="false"]:hover {
        background-color: #eff3e8;
        border-color: #486a14;
        color: #486a14;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

REVIEWS_VIEW, COMPETITOR_VIEW = "Customer reviews", "App ratings vs competitors"
if st.sidebar.radio("View", [REVIEWS_VIEW, COMPETITOR_VIEW]) == COMPETITOR_VIEW:
    competitor_view.render()
    st.stop()  # the filters and charts below belong to the reviews view

df = load_data()

# ---------------------------------------------------------------------------
# Sidebar filters
# ---------------------------------------------------------------------------

st.sidebar.title("⚡ Filters")

sources = ["All"] + sorted(df["source"].unique().tolist())
selected_source = st.sidebar.pills("Store", sources, default="All") or "All"

sentiments = ["All", "positive", "neutral", "negative"]
selected_sentiment = st.sidebar.pills("Sentiment", sentiments, default="All") or "All"

ratings = ["All"] + [str(r) for r in sorted(df["rating"].dropna().unique().astype(int).tolist())]
selected_rating = st.sidebar.selectbox("Rating", ratings)

topic_options = TOPICS
selected_topics = st.sidebar.multiselect("Topics (any match)", topic_options)

min_date = df["date_posted"].min().date()
max_date = df["date_posted"].max().date()
default_start = max(min_date, max_date - timedelta(days=6))  # last 7 days by default
date_range = st.sidebar.date_input("Date range", value=(default_start, max_date), min_value=min_date, max_value=max_date)

# Apply filters


def apply_filters(frame: pd.DataFrame) -> pd.DataFrame:
    """Apply every sidebar filter except the date range."""
    if selected_source != "All":
        frame = frame[frame["source"] == selected_source]
    if selected_sentiment != "All":
        frame = frame[frame["sentiment"] == selected_sentiment]
    if selected_rating != "All":
        frame = frame[frame["rating"] == int(selected_rating)]
    if selected_topics:
        wanted = set(selected_topics)
        frame = frame[[not wanted.isdisjoint(t) for t in frame["topics_list"]]]
    return frame


matching = apply_filters(df)
filtered = matching
if len(date_range) == 2:
    start, end = date_range
    filtered = matching[matching["date"].between(start, end)]

# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------

ACORN_SVG = """
<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 80 96" width="54" height="54">
  <!-- Stem -->
  <path d="M40 4 C43 4 47 8 44 17" stroke="#4a2c0a" stroke-width="3.5"
        fill="none" stroke-linecap="round"/>
  <!-- Cap depth shadow -->
  <ellipse cx="40" cy="42" rx="30" ry="14" fill="#2d4a0a" opacity="0.25"/>
  <!-- Cap body -->
  <ellipse cx="40" cy="39" rx="30" ry="14" fill="#486a14"/>
  <!-- Cap hatching texture -->
  <path d="M14 36 Q28 30 40 31 Q52 30 66 36" stroke="#6a9c20" stroke-width="1.2" fill="none" opacity="0.7"/>
  <path d="M12 40 Q26 34 40 35 Q54 34 68 40" stroke="#6a9c20" stroke-width="1.2" fill="none" opacity="0.7"/>
  <path d="M15 44 Q29 38 40 39 Q51 38 65 44" stroke="#6a9c20" stroke-width="1.2" fill="none" opacity="0.6"/>
  <!-- Nut body -->
  <path d="M13 47 Q9 70 40 92 Q71 70 67 47 Z" fill="#b8721f"/>
  <!-- Nut highlight -->
  <path d="M21 54 Q19 70 34 84" stroke="#d9962e" stroke-width="7"
        fill="none" stroke-linecap="round" opacity="0.35"/>
  <!-- Cap-to-nut seam -->
  <path d="M13 47 Q40 52 67 47" stroke="#7a3c10" stroke-width="1.5" fill="none" opacity="0.45"/>
</svg>
"""
# st.html strips inline <svg>, so embed it as an image
ACORN_B64 = base64.b64encode(ACORN_SVG.strip().encode()).decode()

st.html(
    f'<div style="display:flex;align-items:center;gap:14px;margin-bottom:2px">'
    f'<img alt="" width="54" height="54" src="data:image/svg+xml;base64,{ACORN_B64}">'
    f'<span style="font-size:2.1rem;font-weight:700;color:#2d2d2d;letter-spacing:-0.5px">'
    f'Acorn &mdash; Customer Insights'
    f'</span></div>'
)
st.caption(f"Data from {min_date} to {max_date} · {len(df)} total reviews analysed")
latest_by_source = df.groupby("source")["date_posted"].max()
for name, latest in latest_by_source.items():
    if (latest_by_source.max() - latest).days > STALE_AFTER_DAYS:
        st.caption(f"⚠️ No {name} reviews collected since {latest.date()}")

# ---------------------------------------------------------------------------
# KPI row
# ---------------------------------------------------------------------------

total = len(filtered)
positive = (filtered["sentiment"] == "positive").sum()
negative = (filtered["sentiment"] == "negative").sum()
avg_rating = filtered["rating"].mean()
pos_pct = (positive / total * 100) if total else 0

k1, k2, k3, k4 = st.columns(4)
k1.metric("Total Reviews", f"{total:,}")

neg_pct = (negative / total * 100) if total else 0
k2.markdown(
    f"<p style='font-size:0.875rem;color:#5f6971;margin:0'>Positive</p>"
    f"<p style='font-size:1.95rem;font-weight:700;color:#16a34a;margin:0;line-height:1.2'>{positive:,}</p>"
    f"<p style='font-size:0.8rem;color:#16a34a;margin:0'>↑ {pos_pct:.0f}%</p>",
    unsafe_allow_html=True,
)
k3.markdown(
    f"<p style='font-size:0.875rem;color:#5f6971;margin:0'>Negative</p>"
    f"<p style='font-size:1.95rem;font-weight:700;color:#dc2626;margin:0;line-height:1.2'>{negative:,}</p>"
    f"<p style='font-size:0.8rem;color:#dc2626;margin:0'>↑ {neg_pct:.0f}%</p>",
    unsafe_allow_html=True,
)
k4.metric("Avg Rating", f"{avg_rating:.2f} ★" if not pd.isna(avg_rating) else "—")

st.divider()

# ---------------------------------------------------------------------------
# Executive Summary
# ---------------------------------------------------------------------------


def period_stats(frame: pd.DataFrame) -> dict:
    """Compute aggregated stats for a slice of reviews."""
    if frame.empty:
        return {}

    topic_counts = Counter(t for topics in frame["topics_list"] for t in topics)
    sentiment_counts = frame["sentiment"].value_counts().to_dict()
    avg_r = frame["rating"].mean()

    # Sample up to 30 insights — prioritise negative ones for richer signal
    neg = frame[frame["sentiment"] == "negative"]["insight"].dropna().tolist()
    pos = frame[frame["sentiment"] == "positive"]["insight"].dropna().tolist()
    sample_insights = (neg[:20] + pos[:10])[:30]

    return {
        "total": len(frame),
        "avg_rating": round(float(avg_r), 2) if not pd.isna(avg_r) else None,
        "sentiment": sentiment_counts,
        "topics": dict(topic_counts.most_common()),
        "sample_insights": sample_insights,
    }


def build_summary_prompt(current: dict, prior: dict, current_range: str, prior_range: str) -> str:
    """Build the prompt for the AI executive summary, requesting structured JSON output."""
    def fmt(stats: dict) -> str:
        if not stats:
            return "  No data available."
        lines = [
            f"  Reviews: {stats['total']}",
            f"  Avg rating: {stats['avg_rating'] or 'N/A'}",
            f"  Sentiment: {stats['sentiment']}",
            f"  Topics (by mention count): {stats['topics']}",
            "  Sample insights (up to 30):",
        ]
        for ins in stats.get("sample_insights", []):
            lines.append(f"    - {ins}")
        return "\n".join(lines)

    return f"""You are an analyst for the utility company digital team. Return ONLY a JSON object — no prose, no markdown fences.

CURRENT PERIOD ({current_range}):
{fmt(current)}

PRIOR PERIOD ({prior_range}):
{fmt(prior)}

Return exactly this JSON shape:
{{
  "snapshot": "X reviews · Y★ avg · Z% negative",
  "vs_prior": "one short phrase on volume/sentiment change vs prior, e.g. +145% volume, negative up 24%→63%",
  "top_issues": [
    {{"topic": "Login", "count": 110, "detail": "max 8 words on what users say"}},
    {{"topic": "Billing", "count": 85, "detail": "max 8 words on what users say"}},
    {{"topic": "App Crash", "count": 81, "detail": "max 8 words on what users say"}}
  ],
  "key_change": "one sentence on the single most significant shift vs prior period",
  "recommendation": "one actionable sentence for the product team"
}}

Include the top 3 topics by mention count. Keep all strings terse."""


def get_api_key() -> str:
    # Streamlit Cloud secrets take priority, then environment variable
    try:
        return st.secrets["ANTHROPIC_API_KEY"]
    except (KeyError, FileNotFoundError):
        return os.environ.get("ANTHROPIC_API_KEY", "")


st.subheader("Executive Summary")

# Derive the prior period (same length, immediately before the selected range)
if len(date_range) == 2:
    sel_start, sel_end = date_range
    period_days = (sel_end - sel_start).days + 1  # both ends inclusive
    prior_end = sel_start - timedelta(days=1)
    prior_start = prior_end - timedelta(days=period_days - 1)
    current_range_str = f"{sel_start} to {sel_end}"
    prior_range_str = f"{prior_start} to {prior_end}"

    prior_slice = matching[matching["date"].between(prior_start, prior_end)]
else:
    current_range_str = "selected period"
    prior_range_str = "prior period"
    prior_slice = pd.DataFrame()

api_key = get_api_key()


@st.cache_data(ttl=24 * 3600, max_entries=200, show_spinner="Generating summary…")
def generate_summary(prompt: str, _api_key: str) -> dict:
    """Ask Claude for the summary. Cached by prompt and shared by all visitors."""
    message = anthropic.Anthropic(api_key=_api_key).messages.create(
        model=MODEL_NAME,
        max_tokens=4096,  # includes thinking, which is on by default
        output_config={"effort": MODEL_EFFORT},
        messages=[{"role": "user", "content": prompt}],
    )
    text = next(block.text for block in message.content if block.type == "text")
    return json.loads(re.search(r"\{.*\}", text, re.DOTALL).group(0))


def render_summary_card(data: dict) -> None:
    """Render the structured JSON summary as an infographic card.

    Values are escaped: they are model output based on public review text.
    """
    def text(source: dict, key: str) -> str:
        return escape(str(source.get(key, "")))

    snap_col, change_col = st.columns([3, 2])
    with snap_col:
        st.markdown(
            f"<div style='font-size:1.1rem;font-weight:700;color:#2d2d2d'>{text(data, 'snapshot')}</div>",
            unsafe_allow_html=True,
        )
    with change_col:
        st.markdown(
            f"<div style='font-size:0.85rem;color:#5f6971;text-align:right;padding-top:4px'>{text(data, 'vs_prior')}</div>",
            unsafe_allow_html=True,
        )

    PILL_COLOURS = (
        ["#166534", "#15803d", "#16a34a"]   # greens — positive-leaning period
        if neg_pct < 25
        else ["#9d131f", "#c0392b", "#e67e22"]  # reds/amber — negative-leaning
    )
    issues = data.get("top_issues", [])
    pills_html = "<div style='display:flex;gap:8px;flex-wrap:wrap;margin:10px 0'>"
    for i, issue in enumerate(issues):
        bg = PILL_COLOURS[i % len(PILL_COLOURS)]
        pills_html += (
            f"<div style='background:{bg};color:#fff;border-radius:4px;"
            f"padding:6px 12px;font-size:0.82rem;line-height:1.3'>"
            f"<strong>{text(issue, 'topic')} ({text(issue, 'count')})</strong>"
            f"<br>{text(issue, 'detail')}</div>"
        )
    pills_html += "</div>"
    st.markdown(pills_html, unsafe_allow_html=True)

    left, right = st.columns(2)
    with left:
        st.markdown(
            f"<div style='background:#fff3cd;border-left:4px solid #e6a817;"
            f"border-radius:4px;padding:10px 14px;font-size:0.85rem;color:#2d2d2d'>"
            f"⚠️ <strong>Key change</strong><br>{text(data, 'key_change')}</div>",
            unsafe_allow_html=True,
        )
    with right:
        st.markdown(
            f"<div style='background:#eff3e8;border-left:4px solid #486a14;"
            f"border-radius:4px;padding:10px 14px;font-size:0.85rem;color:#2d2d2d'>"
            f"💡 <strong>Recommendation</strong><br>{text(data, 'recommendation')}</div>",
            unsafe_allow_html=True,
        )


if not api_key:
    st.info("Set `ANTHROPIC_API_KEY` in your environment or Streamlit secrets to enable AI summaries.")
elif total == 0:
    st.info("No reviews in the selected date range.")
else:
    st.caption(
        f"Comparing **{current_range_str}** ({total} reviews) "
        f"against prior period **{prior_range_str}** ({len(prior_slice)} reviews)"
    )

    prompt = build_summary_prompt(
        period_stats(filtered), period_stats(prior_slice), current_range_str, prior_range_str
    )
    if st.button("↺ Refresh", type="secondary"):
        generate_summary.clear(prompt, api_key)
    try:
        render_summary_card(generate_summary(prompt, api_key))
    except Exception as exc:  # the rest of the dashboard works without the summary
        st.warning(f"The AI summary is unavailable right now ({type(exc).__name__}).")

st.divider()

# ---------------------------------------------------------------------------
# Row 1: Sentiment over time | Rating distribution
# ---------------------------------------------------------------------------

col1, col2 = st.columns([2, 1])

with col1:
    st.subheader("Sentiment over time")
    weekly = (
        filtered.groupby(["week", "sentiment"])
        .size()
        .reset_index(name="count")
    )
    if not weekly.empty:
        fig = px.bar(
            weekly,
            x="week",
            y="count",
            color="sentiment",
            color_discrete_map={"positive": "#22c55e", "neutral": "#94a3b8", "negative": "#ef4444"},
            labels={"week": "", "count": "Reviews", "sentiment": "Sentiment"},
            barmode="stack",
        )
        fig.update_layout(margin=dict(t=50, b=0), height=300, legend=dict(orientation="h", y=1.02, yanchor="bottom"))
        st.plotly_chart(fig, width="stretch")
    else:
        st.info("No data for selected filters.")

with col2:
    st.subheader("Rating distribution")
    rating_counts = filtered["rating"].dropna().astype(int).value_counts().sort_index()
    if not rating_counts.empty:
        colours = ["#ef4444", "#f97316", "#eab308", "#84cc16", "#22c55e"]
        fig = go.Figure(go.Bar(
            x=[f"{r}★" for r in rating_counts.index],
            y=rating_counts.values,
            marker_color=[colours[r - 1] for r in rating_counts.index],
            text=rating_counts.values,
            textposition="outside",
        ))
        fig.update_layout(margin=dict(t=10, b=0), height=300, showlegend=False, yaxis_title="Reviews")
        st.plotly_chart(fig, width="stretch")
    else:
        st.info("No data.")

# ---------------------------------------------------------------------------
# Row 2: Topic breakdown | Source split
# ---------------------------------------------------------------------------

col3, col4 = st.columns([2, 1])

with col3:
    st.subheader("Topics breakdown")
    topic_df = filtered[["topics_list", "sentiment"]].explode("topics_list")
    topic_df = topic_df.rename(columns={"topics_list": "topic"})
    if not topic_df.empty:
        topic_sentiment = (
            topic_df.groupby(["topic", "sentiment"])
            .size()
            .reset_index(name="count")
        )
        topic_totals = topic_df.groupby("topic").size().reset_index(name="total")
        topic_sentiment = topic_sentiment.merge(topic_totals, on="topic")
        topic_sentiment = topic_sentiment.sort_values("total", ascending=True)
        fig = px.bar(
            topic_sentiment,
            y="topic",
            x="count",
            color="sentiment",
            color_discrete_map={"positive": "#22c55e", "neutral": "#94a3b8", "negative": "#ef4444"},
            orientation="h",
            labels={"topic": "", "count": "Reviews", "sentiment": "Sentiment"},
            barmode="stack",
        )
        fig.update_layout(margin=dict(t=50, b=0), height=350, legend=dict(orientation="h", y=1.02, yanchor="bottom"))
        st.plotly_chart(fig, width="stretch")
    else:
        st.info("No data.")

with col4:
    st.subheader("Store split")
    source_counts = filtered["source"].value_counts()
    if not source_counts.empty:
        colour_map = {
            "AppStore": "#3b82f6",
            "PlayStore": "#8b5cf6",
            "Trustpilot": "#00b67a",
        }
        colours = [colour_map.get(s, "#94a3b8") for s in source_counts.index]
        fig = px.pie(
            values=source_counts.values,
            names=source_counts.index,
            color_discrete_sequence=colours,
            hole=0.45,
        )
        fig.update_layout(margin=dict(t=10, b=0), height=350, legend=dict(orientation="h", y=-0.1))
        st.plotly_chart(fig, width="stretch")
    else:
        st.info("No data.")

st.divider()

# ---------------------------------------------------------------------------
# Row 3: Review table
# ---------------------------------------------------------------------------

st.subheader(f"Reviews ({total:,})")

display_cols = ["date_posted", "source", "rating", "sentiment", "topics_list", "body"]
table = filtered[display_cols].rename(columns={
    "date_posted": "Date",
    "source": "Store",
    "rating": "★",
    "sentiment": "Sentiment",
    "topics_list": "Topics",
    "body": "Review",
})
table["Date"] = table["Date"].dt.strftime("%Y-%m-%d")
table["Topics"] = table["Topics"].apply(lambda t: ", ".join(t))

st.dataframe(
    table,
    width="stretch",
    height=400,
    column_config={
        "★": st.column_config.NumberColumn(format="%d ★"),
        "Review": st.column_config.TextColumn(width="large"),
    },
)

st.divider()
st.markdown("<p style='text-align:center; color:gray; font-size:0.85rem;'>Made by Vishnu Prasad</p>", unsafe_allow_html=True)
