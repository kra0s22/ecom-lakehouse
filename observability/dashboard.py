"""F6-5 - Observability dashboard (Streamlit) over the `metrics` table.

Dimensions shown: freshness, volume, duration, tests and lineage.

Run (the `dashboard` service or locally):
    streamlit run dashboard.py --server.port 8501
Open: http://localhost:8501
"""
from __future__ import annotations

import os

import duckdb
import pandas as pd
import streamlit as st

WAREHOUSE = os.environ.get("DBT_DUCKDB_PATH", "../data/warehouse.duckdb")
FRESHNESS_ALERT_MINUTES = float(os.environ.get("MAX_FRESHNESS_MINUTES", "1440"))


@st.cache_data(ttl=30)
def load_metrics() -> pd.DataFrame:
    """Read the whole `metrics` table as a DataFrame (hence the 30s cache)."""
    con = duckdb.connect(WAREHOUSE, read_only=True)
    try:
        return con.execute(
            "SELECT recorded_at, run_id, metric, subject, value_num, value_str "
            "FROM metrics ORDER BY recorded_at"
        ).fetch_df()
    finally:
        con.close()


def latest_values(df: pd.DataFrame) -> dict[str, pd.Series]:
    """Latest row per metric (the most recent in time)."""
    return {name: group.sort_values("recorded_at").iloc[-1] for name, group in df.groupby("metric")}


def main() -> None:
    st.set_page_config(page_title="ecom-lakehouse · observability", page_icon="📊", layout="wide")
    st.title("📊 ecom-lakehouse · Observability")
    st.caption(f"warehouse: `{WAREHOUSE}`")

    df = load_metrics()
    if df.empty:
        st.warning("No metrics yet. Run the `ecom_pipeline` DAG.")
        return

    latest = latest_values(df)

    # --- KPIs ----------------------------------------------------------------
    c1, c2, c3, c4 = st.columns(4)
    freshness = latest.get("freshness_minutes")
    if freshness is not None:
        stale = freshness.value_num > FRESHNESS_ALERT_MINUTES
        c1.metric(
            "Source freshness (min)",
            f"{freshness.value_num:,.0f}",
            delta="ALERT" if stale else "OK",
            delta_color="inverse",
        )
    rows = df[(df.metric == "rows") & (df.subject == "fact_orders")]
    if not rows.empty:
        c2.metric("fact_orders rows", f"{rows.sort_values('recorded_at').iloc[-1].value_num:,.0f}")
    tests = latest.get("tests_failed")
    if tests is not None:
        c3.metric("Failed dbt tests", f"{tests.value_num:,.0f}")
    duration = latest.get("duration_seconds")
    if duration is not None:
        c4.metric("Last run duration (s)", f"{duration.value_num:,.1f}")

    source = latest.get("source_used")
    if source is not None:
        st.info(f"Lineage: the last ingestion was served from **{source.value_str}**")

    # --- Charts --------------------------------------------------------------
    st.subheader("Source freshness (min)")
    freshness_series = df[df.metric == "freshness_minutes"]
    if not freshness_series.empty:
        st.line_chart(freshness_series, x="recorded_at", y="value_num")

    st.subheader("Volume per table (rows)")
    volume = df[df.metric == "rows"]
    if not volume.empty:
        st.line_chart(volume.pivot_table(index="recorded_at", columns="subject", values="value_num"))

    st.subheader("Run duration (s)")
    duration_series = df[df.metric == "duration_seconds"]
    if not duration_series.empty:
        st.line_chart(duration_series, x="recorded_at", y="value_num")

    # --- Latest run detail ---------------------------------------------------
    st.subheader("Latest run")
    last_run = df.sort_values("recorded_at").iloc[-1].run_id
    st.dataframe(
        df[df.run_id == last_run][["metric", "layer", "subject", "value_num", "value_str", "recorded_at"]],
        use_container_width=True,
        hide_index=True,
    )


if __name__ == "__main__":
    main()
