
import sqlite3
import pandas as pd
import streamlit as st
import time
from datetime import datetime

DB = "coldchain.db"

st.set_page_config(
    page_title="Savanna Fresh Cold Chain Monitor",
    page_icon="🌡️",
    layout="wide"
)

st.title("🌡️ Savanna Fresh Foods")
st.subheader("Real-Time IoT Cold Chain Monitoring")

def load_data():
    conn = sqlite3.connect(DB)
    df = pd.read_sql_query(
        "SELECT * FROM windows ORDER BY window_start DESC",
        conn
    )
    conn.close()
    return df

df = load_data()

st.caption(
    "Dashboard refreshed: "
    + datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
)

if df.empty:
    st.warning("Waiting for five-minute sensor windows...")
else:
    latest = (
        df.sort_values("window_start", ascending=False)
        .drop_duplicates(subset=["device_id"])
    )

    if df["processed_at"].notna().any():
        data_as_of = df["processed_at"].dropna().max()
    else:
        data_as_of = "Not available"

    st.info(f"Data as of: {data_as_of}")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric("Cold Rooms", latest["device_id"].nunique())
    col2.metric("Average Temperature", f"{latest['avg_c'].mean():.2f} °C")
    col3.metric("Recorded Windows", len(df))
    col4.metric(
        "Maximum Temperature",
        f"{latest['max_c'].max():.2f} °C"
    )

    st.divider()

    st.subheader("Latest Cold Room Readings")

    display_columns = [
        "device_id", "window_start", "window_end",
        "avg_c", "min_c", "max_c", "n", "status"
    ]

    st.dataframe(
        latest[display_columns],
        use_container_width=True,
        hide_index=True
    )

    st.subheader("Temperature Trends")

    chart_data = df.pivot_table(
        index="window_start",
        columns="device_id",
        values="avg_c"
    ).sort_index()

    st.line_chart(chart_data)

    st.subheader("Temperature Status")

    breached = latest[latest["status"] == "BREACHED"]

    if breached.empty:
        st.success("No recorded temperature breaches.")
    else:
        st.error("Temperature breach recorded!")
        st.dataframe(breached, use_container_width=True)

    st.subheader("All Five-Minute Processing Windows")
    st.dataframe(df, use_container_width=True, hide_index=True)

time.sleep(5)
st.rerun()
