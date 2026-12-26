import pandas as pd
import streamlit as st  
from datetime import date, timedelta
from utils import _build_common_filters
from utility.connection import get_connection_for_analysis

def _get_period_metrics(df: pd.DataFrame, period_name: str) -> dict:
    row = df[df["period"] == period_name]
    if row.empty or row["total_ingested"].values[0] == 0:
        return {"dq_score": 0.0, "total": 0, "valid": 0, "error": 0, "warn": 0}
    r = row.iloc[0]
    score = (r["valid_records"] / r["total_ingested"]) * 100
    return {
        "dq_score": score,
        "total": int(r["total_ingested"]),
        "valid": int(r["valid_records"]),
        "error": int(r["error_records"]),
        "warn": int(r["warn_records"]),
    }


@st.cache_data(ttl=300)
def load_dq_kpi_data(
    start_date: date, end_date: date, selected_table: str
) -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "period": pd.Series(dtype="string"),
            "total_ingested": pd.Series(dtype="int64"),
            "valid_records": pd.Series(dtype="int64"),
            "error_records": pd.Series(dtype="int64"),
            "warn_records": pd.Series(dtype="int64"),
        }
    )
    try:
        period_days = (end_date - start_date).days + 1
        prev_end = start_date - timedelta(days=1)
        prev_start = prev_end - timedelta(days=period_days - 1)

        base_params, table_filter, _ = _build_common_filters(
            start_date, end_date, selected_table
        )
        kpi_params = {**base_params, "prev_start": str(prev_start)}

        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query = f"""
                SELECT
                    CASE WHEN run_date >= :start_date THEN 'current' ELSE 'previous' END AS period,
                    COALESCE(SUM(total_ingested), 0) AS total_ingested,
                    COALESCE(SUM(valid_records), 0) AS valid_records,
                    COALESCE(SUM(error_records), 0) AS error_records,
                    COALESCE(SUM(warn_records), 0) AS warn_records
                FROM quarantine_summary
                WHERE run_date BETWEEN :prev_start AND :end_date {table_filter}
                GROUP BY run_date
            """
            cursor.execute(query, parameters=kpi_params)
            df = pd.DataFrame(
                cursor.fetchall(), columns=[desc[0] for desc in cursor.description]
            )
    except Exception as e:
        st.error(
            title="Get error while execute load_dq_kpi_data",
            icon="🚨",
            body=str(e),
        )
    return df



def render_dq_kpi_cards(df_kpi: pd.DataFrame):
    st.divider()
    curr = _get_period_metrics(df_kpi, "current")
    prev = _get_period_metrics(df_kpi, "previous")

    k1, k2, k3, k4, k5 = st.columns(5)
    with k1:
        with st.container(border=True):
            st.metric(
                "Overall DQ Score",
                f"{curr['dq_score']:.2f}%",
                f"{curr['dq_score'] - prev['dq_score']:+.2f}% vs previous",
            )
    with k2:
        with st.container(border=True):
            st.metric(
                "Total Ingested",
                f"{curr['total']:,}",
                f"{curr['total'] - prev['total']:+,}",
            )
    with k3:
        with st.container(border=True):
            st.metric(
                "Valid Records",
                f"{curr['valid']:,}",
                f"{curr['valid'] - prev['valid']:+,}",
            )
    with k4:
        with st.container(border=True):
            st.metric(
                "Quarantined - Errors",
                f"{curr['error']:,}",
                f"{curr['error'] - prev['error']:+,}",
                delta_color="inverse",
            )
    with k5:
        with st.container(border=True):
            st.metric(
                "Quarantined - Warnings",
                f"{curr['warn']:,}",
                f"{curr['warn'] - prev['warn']:+,}",
                delta_color="inverse",
            )

