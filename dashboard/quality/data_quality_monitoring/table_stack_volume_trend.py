import pandas as pd
import streamlit as st  
from datetime import date
import plotly.express as px
import plotly.graph_objects as go
from utils import _build_common_filters
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_dq_summary_trend_data(
    start_date: date, end_date: date, selected_table: str
) -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "run_date": pd.Series(dtype="datetime64[ns]"),
            "table_name": pd.Series(dtype="string"),
            "valid_records": pd.Series(dtype="int64"),
            "warn_records": pd.Series(dtype="int64"),
            "error_records": pd.Series(dtype="int64"),
            "total_ingested": pd.Series(dtype="int64"),
        }
    )
    try:
        base_params, table_filter, _ = _build_common_filters(
            start_date, end_date, selected_table
        )
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query = f"""
                SELECT
                    run_date,
                    table_name,
                    SUM(valid_records) AS valid_records,
                    SUM(warn_records) AS warn_records,
                    SUM(error_records) AS error_records,
                    SUM(total_ingested) AS total_ingested
                FROM quarantine_summary
                WHERE run_date BETWEEN :start_date AND :end_date {table_filter}
                GROUP BY run_date, table_name
            """
            cursor.execute(query, parameters=base_params)
            df = pd.DataFrame(
                cursor.fetchall(), columns=[desc[0] for desc in cursor.description]
            )
    except Exception as e:
        st.error(
            title="Get error while execute load_dq_summary_trend_data",
            icon="🚨",
            body=str(e),
        )
    return df


def render_dq_table_stacked_and_volume_trend(df_summary: pd.DataFrame):
    st.divider()
    col_stack, col_trend = st.columns(2)

    with col_stack:
        with st.container(border=True):
            st.markdown("#### 📊 Data Quality by Table)")
            st.caption("Proportional breakdown of Valid, Warning, and Error records")
            if not df_summary.empty:
                df_tbl = df_summary.groupby("table_name", as_index=False)[
                    ["valid_records", "warn_records", "error_records", "total_ingested"]
                ].sum()
                df_tbl["Valid %"] = (
                    df_tbl["valid_records"] / df_tbl["total_ingested"]
                ) * 100
                df_tbl["Warning %"] = (
                    df_tbl["warn_records"] / df_tbl["total_ingested"]
                ) * 100
                df_tbl["Error %"] = (
                    df_tbl["error_records"] / df_tbl["total_ingested"]
                ) * 100

                fig_stack = px.bar(
                    df_tbl,
                    x="table_name",
                    y=["Valid %", "Warning %", "Error %"],
                    orientation="v",
                    color_discrete_map={
                        "Valid %": "#2ecc71",
                        "Warning %": "#f39c12",
                        "Error %": "#e74c3c",
                    },
                    labels={
                        "value": "Percentage (%)",
                        "table_name": "",
                        "variable": "Status",
                    },
                )
                fig_stack.update_layout(
                    barmode="stack",
                    height=350,
                    margin=dict(t=20, b=20),
                )
                st.plotly_chart(fig_stack, width="stretch")
            else:
                st.warning("No data")

    with col_trend:
        with st.container(border=True):
            st.markdown("#### 📈 Volume & DQ Score Trend")
            st.caption("Daily ingested record volume against DQ Score")
            if not df_summary.empty:
                df_daily = (
                    df_summary.groupby("run_date", as_index=False)[
                        ["valid_records", "total_ingested"]
                    ]
                    .sum()
                    .sort_values("run_date")
                )
                df_daily["dq_score"] = (df_daily["valid_records"] / df_daily["total_ingested"]) * 100

                avg_score = df_daily["dq_score"].mean()

                fig_combo = go.Figure()
                fig_combo.add_trace(
                    go.Bar(
                        x=df_daily["run_date"],
                        y=df_daily["total_ingested"],
                        name="Total Records",
                        marker_color="#5c6bc0",
                        opacity=0.6,
                        yaxis="y",
                    )
                )
                fig_combo.add_trace(
                    go.Scatter(
                        x=df_daily["run_date"],
                        y=df_daily["dq_score"],
                        name="DQ Score (%)",
                        mode="lines+markers",
                        line=dict(color="#2ecc71", width=3),
                        yaxis="y2",
                    )
                )
                fig_combo.add_hline(
                    y=avg_score,
                    line_dash="dash",
                    line_color="#e74c3c",
                    yref="y2",
                    annotation_text="Average Score",
                )
                fig_combo.update_layout(
                    height=350,
                    margin=dict(t=20, b=20),
                    yaxis=dict(title="Total Ingested"),
                    yaxis2=dict(
                        title="DQ Score (%)",
                        overlaying="y",
                        side="right",
                        range=[0, 105],
                    ),
                    legend=dict(orientation="h", y=1.12),
                )
                st.plotly_chart(fig_combo, width="stretch")
            else:
                st.warning("No data")
