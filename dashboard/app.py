import os
from typing import List

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st
from pyhive import hive
from streamlit_autorefresh import st_autorefresh


HIVE_HOST = os.getenv("HIVE_HOST", "localhost")
HIVE_PORT = int(os.getenv("HIVE_PORT", "10000"))
HIVE_DATABASE = os.getenv("HIVE_DATABASE", "wikimedia_analytics")
HIVE_USERNAME = os.getenv("HIVE_USERNAME", "hive")
HIVE_AUTH = os.getenv("HIVE_AUTH", "NOSASL")
REFRESH_SECONDS = int(os.getenv("REFRESH_SECONDS", "30"))
MAP_STYLE = "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json"


st.set_page_config(page_title="Wikimedia Operations Console", layout="wide")


def apply_theme() -> None:
    st.markdown(
        """
        <style>
        :root {
          --bg: #081018;
          --panel: #101923;
          --panel-2: #0c151d;
          --border: #243241;
          --text: #e8f0f7;
          --muted: #93a4b5;
          --cyan: #22d3ee;
          --teal: #2dd4bf;
          --amber: #f59e0b;
          --red: #ef4444;
        }

        [data-testid="stAppViewContainer"] {
          background:
            radial-gradient(circle at 10% 0%, rgba(34, 211, 238, 0.10), transparent 28rem),
            linear-gradient(180deg, #081018 0%, #0b1118 100%);
          color: var(--text);
        }

        [data-testid="stHeader"] {
          background: rgba(8, 16, 24, 0.78);
          border-bottom: 1px solid rgba(148, 163, 184, 0.12);
        }

        .block-container {
          max-width: 1500px;
          padding-top: 1.1rem;
          padding-bottom: 1rem;
        }

        h1, h2, h3, .stMarkdown {
          color: var(--text);
        }

        h1 {
          font-size: 1.75rem;
          font-weight: 700;
          margin: 0 0 0.15rem 0;
        }

        h2, h3 {
          font-size: 1rem;
          font-weight: 650;
          margin-top: 0.3rem;
        }

        .console-subtitle {
          color: var(--muted);
          font-size: 0.88rem;
          margin-bottom: 0.8rem;
        }

        .status-card {
          background: linear-gradient(180deg, rgba(16, 25, 35, 0.98), rgba(12, 21, 29, 0.98));
          border: 1px solid var(--border);
          border-left: 3px solid var(--accent);
          border-radius: 8px;
          padding: 0.72rem 0.78rem;
          min-height: 5.6rem;
          box-shadow: 0 14px 32px rgba(0, 0, 0, 0.22);
        }

        .status-label {
          color: var(--muted);
          font-size: 0.72rem;
          font-weight: 700;
          text-transform: uppercase;
        }

        .status-value {
          color: var(--text);
          font-size: 1.38rem;
          font-weight: 720;
          margin-top: 0.25rem;
          line-height: 1.12;
        }

        .status-detail {
          color: var(--muted);
          font-size: 0.78rem;
          margin-top: 0.35rem;
        }

        .panel {
          background: rgba(16, 25, 35, 0.86);
          border: 1px solid var(--border);
          border-radius: 8px;
          padding: 0.85rem 0.95rem 0.95rem;
          box-shadow: 0 16px 38px rgba(0, 0, 0, 0.22);
        }

        .panel-title {
          color: var(--text);
          font-size: 0.92rem;
          font-weight: 700;
          margin-bottom: 0.35rem;
        }

        .panel-note {
          color: var(--muted);
          font-size: 0.76rem;
          margin: -0.2rem 0 0.45rem 0;
        }

        .stDataFrame {
          border: 1px solid rgba(148, 163, 184, 0.14);
          border-radius: 8px;
          overflow: hidden;
        }

        div[data-testid="stAlert"] {
          background: rgba(245, 158, 11, 0.12);
          border: 1px solid rgba(245, 158, 11, 0.35);
          color: var(--text);
        }

        div[data-testid="stCaptionContainer"] {
          color: var(--muted);
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def clean_columns(description: List) -> List[str]:
    return [item[0].split(".")[-1] for item in description]


@st.cache_data(ttl=REFRESH_SECONDS, show_spinner=False)
def run_query(sql: str) -> pd.DataFrame:
    connection = hive.Connection(
        host=HIVE_HOST,
        port=HIVE_PORT,
        username=HIVE_USERNAME,
        database=HIVE_DATABASE,
        auth=HIVE_AUTH,
    )
    try:
        cursor = connection.cursor()
        cursor.execute("SET hive.compute.query.using.stats=false")
        cursor.execute(sql)
        rows = cursor.fetchall()
        columns = clean_columns(cursor.description or [])
        return pd.DataFrame(rows, columns=columns)
    finally:
        connection.close()


def safe_query(sql: str) -> pd.DataFrame:
    try:
        return run_query(sql)
    except Exception:
        st.warning("Hive query is not ready yet; waiting for the next refresh.")
        return pd.DataFrame()


def scalar(df: pd.DataFrame, column: str, default=None):
    if df.empty or column not in df.columns or pd.isna(df.iloc[0][column]):
        return default
    return df.iloc[0][column]


def number_text(value, default: str = "0") -> str:
    if value is None or pd.isna(value):
        return default
    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return str(value)


def signed_number(value) -> str:
    if value is None or pd.isna(value):
        return "0"
    try:
        return f"{int(value):+,}"
    except (TypeError, ValueError):
        return str(value)


def time_text(value, default: str = "waiting") -> str:
    if value is None or pd.isna(value):
        return default
    return pd.to_datetime(value).strftime("%H:%M:%S UTC")


def status_card(label: str, value: str, detail: str, accent: str) -> None:
    st.markdown(
        f"""
        <div class="status-card" style="--accent:{accent};">
          <div class="status-label">{label}</div>
          <div class="status-value">{value}</div>
          <div class="status-detail">{detail}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def panel_start(title: str, note: str = "") -> None:
    note_html = f'<div class="panel-note">{note}</div>' if note else ""
    st.markdown(
        f"""
        <div class="panel">
          <div class="panel-title">{title}</div>
          {note_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def as_numeric(df: pd.DataFrame, columns: List[str]) -> pd.DataFrame:
    for column in columns:
        if column in df.columns:
            df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0)
    return df


def prepare_map_data(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df

    map_df = df.dropna(subset=["latitude", "longitude"]).copy()
    if map_df.empty:
        return map_df

    map_df = as_numeric(
        map_df,
        ["total_events", "bot_events", "human_events", "anomaly_events", "latitude", "longitude"],
    )
    max_events = max(float(map_df["total_events"].max()), 1.0)
    map_df["radius_meters"] = 85000 + (map_df["total_events"] / max_events) * 520000
    map_df["pulse_radius_meters"] = map_df["radius_meters"] * 1.85

    def point_color(row) -> List[int]:
        if row["anomaly_events"] > 0:
            return [239, 68, 68, 210]
        if row["total_events"] > max_events * 0.55:
            return [245, 158, 11, 205]
        return [45, 212, 191, 200]

    def pulse_color(row) -> List[int]:
        if row["anomaly_events"] > 0:
            return [239, 68, 68, 58]
        if row["total_events"] > max_events * 0.55:
            return [245, 158, 11, 48]
        return [34, 211, 238, 44]

    map_df["color"] = map_df.apply(point_color, axis=1)
    map_df["pulse_color"] = map_df.apply(pulse_color, axis=1)
    return map_df


def render_activity_map(map_df: pd.DataFrame) -> None:
    if map_df.empty:
        st.info("Waiting for geocoded wiki activity.")
        return

    layers = [
        pdk.Layer(
            "ScatterplotLayer",
            data=map_df,
            get_position=["longitude", "latitude"],
            get_radius="pulse_radius_meters",
            get_fill_color="pulse_color",
            pickable=False,
            stroked=False,
        ),
        pdk.Layer(
            "ScatterplotLayer",
            data=map_df,
            get_position=["longitude", "latitude"],
            get_radius="radius_meters",
            get_fill_color="color",
            get_line_color=[226, 232, 240, 170],
            line_width_min_pixels=1,
            pickable=True,
            stroked=True,
        ),
    ]
    deck = pdk.Deck(
        layers=layers,
        initial_view_state=pdk.ViewState(latitude=18, longitude=8, zoom=1.25, pitch=0),
        map_style=MAP_STYLE,
        tooltip={
            "html": (
                "<b>{project_label}</b><br/>"
                "{geo_label}<br/>"
                "Events: {total_events}<br/>"
                "Humans: {human_events} | Bots: {bot_events}<br/>"
                "Anomalies: {anomaly_events}"
            ),
            "style": {"backgroundColor": "#0b1118", "color": "#e8f0f7"},
        },
    )
    st.pydeck_chart(deck, use_container_width=True)


def trend_chart(history: pd.DataFrame):
    if history.empty:
        return None

    history = history.copy()
    history["window_start"] = pd.to_datetime(history["window_start"])
    history = as_numeric(history, ["total_events", "bot_events", "human_events", "anomaly_events"])
    trend = history.sort_values("window_start").melt(
        id_vars=["window_start", "anomaly_events"],
        value_vars=["total_events", "human_events", "bot_events"],
        var_name="series",
        value_name="events",
    )
    line = (
        alt.Chart(trend)
        .mark_line(point=False, strokeWidth=2.4)
        .encode(
            x=alt.X("window_start:T", title="Window"),
            y=alt.Y("events:Q", title="Events"),
            color=alt.Color(
                "series:N",
                title="",
                scale=alt.Scale(
                    domain=["total_events", "human_events", "bot_events"],
                    range=["#22d3ee", "#2dd4bf", "#f59e0b"],
                ),
            ),
            tooltip=["window_start:T", "series:N", "events:Q"],
        )
    )
    chart = line
    anomaly_rows = history[history["anomaly_events"] > 0]
    if not anomaly_rows.empty:
        anomaly_points = (
            alt.Chart(anomaly_rows)
            .mark_circle(size=95, color="#ef4444", opacity=0.9)
            .encode(
                x="window_start:T",
                y=alt.Y("total_events:Q"),
                tooltip=["window_start:T", "total_events:Q", "anomaly_events:Q"],
            )
        )
        chart = line + anomaly_points

    return chart.properties(height=280).configure_view(strokeOpacity=0).configure_axis(
        labelColor="#93a4b5",
        titleColor="#93a4b5",
        gridColor="#1f2a36",
    ).configure_legend(labelColor="#cbd5e1", titleColor="#cbd5e1")


def project_chart(projects: pd.DataFrame):
    if projects.empty:
        return None

    projects = as_numeric(projects.copy(), ["total_events", "anomaly_events"])
    return (
        alt.Chart(projects.head(14))
        .mark_bar(cornerRadiusTopRight=3, cornerRadiusBottomRight=3)
        .encode(
            x=alt.X("total_events:Q", title="Events"),
            y=alt.Y("project_label:N", sort="-x", title=""),
            color=alt.Color(
                "anomaly_events:Q",
                title="Anomalies",
                scale=alt.Scale(range=["#2dd4bf", "#f59e0b", "#ef4444"]),
            ),
            tooltip=["wiki:N", "project_label:N", "geo_label:N", "total_events:Q", "anomaly_events:Q"],
        )
        .properties(height=280)
        .configure_view(strokeOpacity=0)
        .configure_axis(labelColor="#93a4b5", titleColor="#93a4b5", gridColor="#1f2a36")
        .configure_legend(labelColor="#cbd5e1", titleColor="#cbd5e1")
    )


apply_theme()

st.markdown("# Wikimedia Operations Console")
st.markdown(
    f"""
    <div class="console-subtitle">
      Live recent-change telemetry from Kafka, Spark Structured Streaming, Hive, and Streamlit.
      Refreshes every {REFRESH_SECONDS} seconds.
    </div>
    """,
    unsafe_allow_html=True,
)

summary = safe_query(
    """
    SELECT
      COUNT(*) AS total_events,
      SUM(CASE WHEN bot = true THEN 1 ELSE 0 END) AS bot_events,
      SUM(CASE WHEN bot = false THEN 1 ELSE 0 END) AS human_events,
      SUM(CASE WHEN is_anomaly = true THEN 1 ELSE 0 END) AS anomaly_events,
      MAX(event_time) AS latest_event_time,
      MAX(batch_id) AS latest_batch
    FROM recentchange_enriched
    """
)

total_events = scalar(summary, "total_events", 0)
bot_events = scalar(summary, "bot_events", 0)
human_events = scalar(summary, "human_events", 0)
anomaly_events = scalar(summary, "anomaly_events", 0)
latest_event_time = scalar(summary, "latest_event_time")
latest_batch = scalar(summary, "latest_batch")

status_cols = st.columns(4, gap="small")
with status_cols[0]:
    status_card("Events stored", number_text(total_events), f"latest batch {number_text(latest_batch, 'none')}", "#22d3ee")
with status_cols[1]:
    status_card("Human edits", number_text(human_events), "non-bot recent changes", "#2dd4bf")
with status_cols[2]:
    status_card("Bot edits", number_text(bot_events), "automated activity", "#f59e0b")
with status_cols[3]:
    status_card("Anomalies", number_text(anomaly_events), f"latest {time_text(latest_event_time).replace(' UTC', '')}", "#ef4444")

activity_map = safe_query(
    """
    SELECT
      wiki,
      project_label,
      geo_label,
      latitude,
      longitude,
      SUM(total_events) AS total_events,
      SUM(bot_events) AS bot_events,
      SUM(human_events) AS human_events,
      SUM(anomaly_events) AS anomaly_events,
      MAX(window_end) AS latest_window,
      MAX(batch_id) AS latest_batch
    FROM wiki_window_metrics
    WHERE latitude IS NOT NULL AND longitude IS NOT NULL
    GROUP BY wiki, project_label, geo_label, latitude, longitude
    ORDER BY total_events DESC
    LIMIT 80
    """
)

latest_events = safe_query(
    """
    SELECT
      event_time,
      wiki,
      project_label,
      geo_label,
      title,
      user_name,
      CASE WHEN bot = true THEN 'bot' ELSE 'human' END AS actor_type,
      length_delta,
      is_anomaly,
      batch_id
    FROM recentchange_enriched
    ORDER BY batch_id DESC, event_time DESC
    LIMIT 35
    """
)

map_df = prepare_map_data(activity_map)
map_col, feed_col = st.columns((1.7, 1))

with map_col:
    st.markdown('<div class="panel-title">Global Project Activity Map</div>', unsafe_allow_html=True)
    st.caption("Map uses wiki/project geography, not editor IP location.")
    render_activity_map(map_df)

with feed_col:
    st.markdown('<div class="panel-title">Newest Edits</div>', unsafe_allow_html=True)
    if latest_events.empty:
        st.info("Waiting for Spark to write enriched events.")
    else:
        feed = latest_events.copy()
        feed["event_time"] = pd.to_datetime(feed["event_time"]).dt.strftime("%H:%M:%S")
        feed["length_delta"] = feed["length_delta"].apply(signed_number)
        feed["is_anomaly"] = feed["is_anomaly"].map({True: "alert", False: ""})
        feed = feed.rename(
            columns={
                "event_time": "time",
                "project_label": "project",
                "geo_label": "region",
                "user_name": "user",
                "actor_type": "actor",
                "length_delta": "delta",
                "is_anomaly": "flag",
            }
        )
        st.dataframe(
            feed[["time", "project", "region", "title", "actor", "delta", "flag"]],
            use_container_width=True,
            hide_index=True,
            height=420,
        )

history = safe_query(
    """
    SELECT
      window_start,
      window_end,
      SUM(total_events) AS total_events,
      SUM(bot_events) AS bot_events,
      SUM(human_events) AS human_events,
      SUM(anomaly_events) AS anomaly_events
    FROM wiki_window_metrics
    GROUP BY window_start, window_end
    ORDER BY window_start DESC
    LIMIT 120
    """
)

trend_col, project_col = st.columns((1.25, 1))
with trend_col:
    st.markdown('<div class="panel-title">Throughput By Minute</div>', unsafe_allow_html=True)
    chart = trend_chart(history)
    if chart is None:
        st.info("Waiting for window metrics.")
    else:
        st.altair_chart(chart, use_container_width=True)

with project_col:
    st.markdown('<div class="panel-title">Top Projects</div>', unsafe_allow_html=True)
    chart = project_chart(activity_map)
    if chart is None:
        st.info("Waiting for project metrics.")
    else:
        st.altair_chart(chart, use_container_width=True)

top_pages = safe_query(
    """
    SELECT
      wiki,
      project_label,
      title,
      SUM(change_count) AS change_count,
      SUM(bot_count) AS bot_count,
      SUM(human_count) AS human_count,
      MAX(max_abs_length_delta) AS max_abs_length_delta
    FROM top_pages_window
    GROUP BY wiki, project_label, title
    ORDER BY change_count DESC
    LIMIT 25
    """
)

anomalies = safe_query(
    """
    SELECT
      event_time,
      wiki,
      project_label,
      geo_label,
      title,
      user_name,
      length_delta,
      comment
    FROM recentchange_enriched
    WHERE is_anomaly = true
    ORDER BY event_time DESC
    LIMIT 25
    """
)

table_col, anomaly_col = st.columns((1.2, 1))
with table_col:
    st.markdown('<div class="panel-title">Most Changed Pages</div>', unsafe_allow_html=True)
    if top_pages.empty:
        st.info("Waiting for page rankings.")
    else:
        pages = as_numeric(top_pages.copy(), ["change_count", "bot_count", "human_count", "max_abs_length_delta"])
        pages = pages.rename(
            columns={
                "project_label": "project",
                "change_count": "changes",
                "bot_count": "bots",
                "human_count": "humans",
                "max_abs_length_delta": "max_delta",
            }
        )
        st.dataframe(pages, use_container_width=True, hide_index=True, height=330)

with anomaly_col:
    st.markdown('<div class="panel-title">Large Edit-Size Changes</div>', unsafe_allow_html=True)
    if anomalies.empty:
        st.info("No large edit-size changes detected yet.")
    else:
        anomaly_table = anomalies.copy()
        anomaly_table["event_time"] = pd.to_datetime(anomaly_table["event_time"]).dt.strftime("%H:%M:%S")
        anomaly_table["length_delta"] = anomaly_table["length_delta"].apply(signed_number)
        anomaly_table = anomaly_table.rename(
            columns={
                "event_time": "time",
                "project_label": "project",
                "geo_label": "region",
                "user_name": "user",
                "length_delta": "delta",
            }
        )
        st.dataframe(
            anomaly_table[["time", "project", "region", "title", "user", "delta", "comment"]],
            use_container_width=True,
            hide_index=True,
            height=330,
        )

st_autorefresh(interval=REFRESH_SECONDS * 1000, key="wikimedia_dashboard_refresh")
