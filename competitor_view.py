"""
competitor_view.py — Dashboard view comparing app ratings of energy companies.

Reads the CSV files written by app_ratings.py.
"""

import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from app_ratings import week_start, weekly_new_ratings
from config import OWN_COMPANY, RATED_APPS, RATINGS_DAILY_CSV, RATINGS_WEEKLY_CSV

# Based on each company's brand colour, adjusted so all pairs stay distinguishable
# with colour blindness. E.ON Next, EDF and Fuse Energy all use red-orange: the
# largest (E.ON) keeps it, EDF gets its navy and Fuse Energy gets amber.
BRAND_COLOURS = {
    "ScottishPower": "#00a457",
    "Octopus Energy": "#f050d0",
    "British Gas": "#0092f5",
    "E.ON Next": "#d01a05",
    "Fuse Energy": "#f2a600",
    "EDF": "#1f4ba8",
}
# A company added to RATED_APPS is grey until it gets a colour above
COLOURS = {company: BRAND_COLOURS.get(company, "#7a7a7a") for company in RATED_APPS}

STORES = {"Both stores": None, "App Store": "AppStore", "Google Play": "PlayStore"}
PERIODS = {"Last 3 months": 13, "Last 6 months": 26, "All": None}
MIN_RATINGS = 10  # a weekly rating based on fewer new ratings is not shown
MIN_REVIEWS = 5  # same, for written reviews


@st.cache_data(ttl=60)
def load_ratings() -> tuple[pd.DataFrame, pd.DataFrame]:
    daily = pd.read_csv(RATINGS_DAILY_CSV, parse_dates=["date"])
    weekly = pd.read_csv(RATINGS_WEEKLY_CSV, parse_dates=["week"])
    return daily, weekly


def combine(frame: pd.DataFrame, period: str, count: str, store: str | None) -> pd.DataFrame:
    """Average the stores together, weighted by how many ratings each one has."""
    if store:
        frame = frame[frame["store"] == store]
    frame = frame.assign(stars=frame["avg_rating"] * frame[count])
    result = frame.groupby([period, "company"], as_index=False)[["stars", count]].sum()
    result["avg_rating"] = result["stars"] / result[count]
    return result.drop(columns="stars")


def combine_new(gains: pd.DataFrame, store: str | None) -> pd.DataFrame:
    """Turn weekly_new_ratings() into one rating per company and week.

    The rating is left empty when it cannot be trusted: too few new ratings, a
    store missing that week, or a store that removed more ratings than it gained.
    """
    if store:
        gains = gains[gains["store"] == store]
    stores = gains.groupby("company")["store"].nunique()
    result = gains.groupby(["week", "company"], as_index=False).agg(
        ratings=("ratings", "sum"), stars=("stars", "sum"),
        fewest=("ratings", "min"), stores=("store", "nunique"),
    )
    average = result["stars"] / result["ratings"].where(result["ratings"] >= MIN_RATINGS)
    trusted = (
        (result["fewest"] >= 0)
        & (result["stores"] == result["company"].map(stores))
        & average.between(0.9, 5.1)  # the stores round, so 5.02 can happen
    )
    result["avg_rating"] = average.where(trusted).clip(1, 5)
    return result[["week", "company", "ratings", "avg_rating"]]


def line_chart(frame: pd.DataFrame, period: str, count: str, unit: str,
               open_week: pd.Timestamp | None = None) -> go.Figure:
    """One line per company. The unfinished `open_week` gets a dotted line."""
    fig = go.Figure()
    periods = sorted(frame[period].unique())
    for company, colour in COLOURS.items():
        rows = frame[frame["company"] == company].set_index(period).reindex(periods)
        if rows["avg_rating"].isna().all():
            continue
        style = dict(color=colour, width=4 if company == OWN_COMPANY else 2)
        hover = f"<b>%{{y:.2f}} ★</b>  {company} (%{{customdata:,.0f}} {unit})<extra></extra>"
        done = rows[rows.index != open_week]
        fig.add_scatter(
            x=done.index, y=done["avg_rating"], customdata=done[count], name=company,
            legendgroup=company, mode="lines+markers", line=style, marker_size=8,
            hovertemplate=hover,
        )
        if open_week in rows.index and pd.notna(rows.loc[open_week, "avg_rating"]):
            tail = rows.iloc[-2:]
            fig.add_scatter(
                x=tail.index, y=tail["avg_rating"], customdata=tail[count], name=company,
                legendgroup=company, showlegend=False, mode="lines+markers",
                line=dict(style, dash="dot"),
                marker=dict(size=[0, 9], color="#ffffff", line=dict(color=colour, width=2)),
                hovertemplate=[None, hover], hoverinfo=["skip", "all"],
            )
    fig.update_layout(
        height=420, margin=dict(t=50, b=0), hovermode="x unified",
        yaxis=dict(title="Average stars", tickformat=".1f"),
        xaxis=dict(hoverformat="%d %b %Y", showgrid=False),
        legend=dict(orientation="h", y=1.02, yanchor="bottom"),
    )
    return fig


def bar_chart(latest: pd.DataFrame) -> go.Figure:
    """Current all-time averages, best at the top."""
    latest = latest.sort_values("avg_rating")
    fig = go.Figure(go.Bar(
        x=latest["avg_rating"], y=latest["company"], orientation="h", width=0.55,
        marker=dict(color=[COLOURS[c] for c in latest["company"]], cornerradius=4),
        text=[f"{v:.2f} ★" for v in latest["avg_rating"]], textposition="outside",
        customdata=latest["ratings"],
        hovertemplate="<b>%{x:.2f} ★</b>  %{y} (%{customdata:,.0f} ratings)<extra></extra>",
    ))
    fig.update_layout(height=300, margin=dict(t=10, b=0), xaxis=dict(range=[0, 5.5], title="Average stars",
                                                                 tickvals=[0, 1, 2, 3, 4, 5]))
    return fig


def rank(frame: pd.DataFrame) -> str:
    """Describe where OWN_COMPANY stands in a one-row-per-company frame."""
    better = (frame["avg_rating"] > frame.loc[OWN_COMPANY, "avg_rating"]).sum()
    return f"#{better + 1} of {frame['avg_rating'].notna().sum()}"


def show_metric(column, label: str, frame: pd.DataFrame, help_text: str) -> None:
    if OWN_COMPANY in frame.index and pd.notna(frame.loc[OWN_COMPANY, "avg_rating"]):
        value = f"{frame.loc[OWN_COMPANY, 'avg_rating']:.2f} ★"
        column.metric(label, value, rank(frame), delta_color="off", delta_arrow="off", help=help_text)
    else:
        column.metric(label, "—", help=help_text)


def render() -> None:
    st.title("App ratings vs competitors")
    if not (os.path.exists(RATINGS_DAILY_CSV) and os.path.exists(RATINGS_WEEKLY_CSV)):
        st.info("No ratings collected yet. Run `python app_ratings.py` first.")
        return
    daily, weekly = load_ratings()

    period_col, store_col = st.columns([1, 2])
    weeks_back = PERIODS[period_col.selectbox("Period", PERIODS, index=1)]
    store = STORES[store_col.pills("Store", STORES, default="Both stores") or "Both stores"]
    st.caption(f"Updated {daily['date'].max():%d %b %Y} · UK stores · refreshed daily")

    today = pd.Timestamp(datetime.now(timezone.utc).date())
    this_week = today - timedelta(days=today.weekday())
    started = daily["date"].min()

    alltime = combine(daily, "date", "ratings", store)
    latest = alltime.sort_values("date").drop_duplicates("company", keep="last").set_index("company")
    alltime["week"] = week_start(alltime["date"])
    alltime = alltime.sort_values("date").drop_duplicates(["week", "company"], keep="last")
    new = combine_new(weekly_new_ratings(daily), store)
    written = combine(weekly, "week", "reviews", store)
    written.loc[written["reviews"] < MIN_REVIEWS, "avg_rating"] = float("nan")

    def week_of(start) -> pd.DataFrame:
        return new[new["week"] == start].set_index("company")

    last_week = week_of(this_week - timedelta(weeks=1))
    week_before = week_of(this_week - timedelta(weeks=2))
    current = week_of(this_week)

    if weeks_back:
        start = this_week - timedelta(weeks=weeks_back)
        alltime, new, written = (f[f["week"] >= start] for f in (alltime, new, written))

    st.subheader(OWN_COMPANY)
    left, middle, right = st.columns(3)
    show_metric(left, "All-time rating", latest, "Average of all star ratings, as shown in the store.")
    show_metric(middle, "Last full week", last_week, "Average of all new star ratings that week.")
    show_metric(right, "This week so far", current, "Average of all new star ratings since Monday.")

    st.subheader("Rating each week")
    st.caption(
        "Average of **all** new star ratings in each week, with or without a written review. Estimated "
        "from the daily change in each app's average and number of ratings, because stores do not list "
        "star-only ratings. The hollow dot is the current, unfinished week."
    )
    if new["avg_rating"].notna().any():
        st.plotly_chart(line_chart(new, "week", "ratings", "new ratings", this_week), width="stretch")
    else:
        st.info(
            f"Collecting data since {started:%d %b %Y}. An app appears here once it has at least "
            f"{MIN_RATINGS} new ratings, and the first full week is the one starting "
            f"{week_start(pd.Series([started]))[0] + timedelta(weeks=1):%d %b %Y}."
        )

    st.subheader("All-time rating")
    if alltime["week"].nunique() > 1:
        st.caption("Average of all star ratings at the end of each week, as shown in the store.")
        st.plotly_chart(line_chart(alltime, "week", "ratings", "ratings"), width="stretch")
    else:
        st.caption(
            "Average of all star ratings, as shown in the store today. Stores do not publish past "
            f"values, so this becomes a weekly chart as history builds up from {started:%d %b %Y}."
        )
        st.plotly_chart(bar_chart(latest.reset_index()), width="stretch")

    st.subheader("The numbers")
    table = pd.DataFrame({
        "All-time ★": latest["avg_rating"],
        "Ratings": latest["ratings"],
        "Last full week ★": last_week["avg_rating"],
        "Change on week before": last_week["avg_rating"] - week_before["avg_rating"],
        "New ratings last full week": last_week["ratings"],
    }).reindex([c for c in RATED_APPS if c in latest.index])
    table = table.rename_axis("App").reset_index()
    two_decimals = st.column_config.NumberColumn(format="%.2f")
    whole = st.column_config.NumberColumn(format="localized")
    st.dataframe(table, width="stretch", hide_index=True, column_config={
        "App": st.column_config.TextColumn(width="medium"),
        "All-time ★": two_decimals,
        "Last full week ★": two_decimals,
        "Change on week before": st.column_config.NumberColumn(format="%+.2f"),
        "Ratings": whole,
        "New ratings last full week": whole,
    })
    with st.expander("Every week"):
        history = new.pivot(index="week", columns="company", values="avg_rating")
        history = history.reindex(columns=list(RATED_APPS)).sort_index(ascending=False)
        history.index = history.index.strftime("%Y-%m-%d")
        st.dataframe(history, width="stretch", column_config=dict.fromkeys(history, two_decimals))

    with st.expander("Written reviews only (6 months of history)"):
        st.caption(
            "Not comparable with the ratings above: people who write a review tend to be less happy than "
            f"those who only tap a star. Weeks with fewer than {MIN_REVIEWS} reviews are left out."
        )
        if written["avg_rating"].notna().any():
            st.plotly_chart(line_chart(written, "week", "reviews", "reviews", this_week), width="stretch")
        else:
            st.info("Not enough reviews for this selection.")
