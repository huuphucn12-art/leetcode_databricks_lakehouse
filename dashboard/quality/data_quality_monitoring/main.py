import streamlit as st
from datetime import date, timedelta

from .kpi_metric import *
from .quarantine_inspector import *
from .rule_pareto_heatmap import *
from .table_stack_volume_trend import *

def render_data_quality_monitoring_dashboard():
    # Filter 
    f_col1, f_col2, f_col3, f_col4 = st.columns(4)
    with f_col1:
        default_start = date.today() - timedelta(days=30)
        date_range = st.date_input(
            "Date Range",
            value=(default_start, date.today()),
            max_value=date.today(),
            key="date_key_range",
        )
        start_date = date_range[0]
        end_date = date_range[1] if len(date_range) > 1 else date_range[0]

    with f_col2:
        tables = [
            "All",
            "submission",
            "contest",
            "question_information",
            "question_topic",
            "question_daily"
        ]
        selected_table = st.selectbox("Table Name", tables, key="select_1")

    with f_col3:
        selected_severity = st.selectbox(
            "Severity", ["All", "ERROR", "WARN"], key="select_2"
        )

    with f_col4:
        selected_category = st.selectbox(
            "Rule Category",
            ["All", "Completeness", "Uniqueness", "Range/Validity"],
            key="select_3",
        )

    # Load Data
    df_kpi = load_dq_kpi_data(start_date, end_date, selected_table)
    df_summary = load_dq_summary_trend_data(start_date, end_date, selected_table)
    df_rules = load_dq_rule_metrics_data(
        start_date, end_date, selected_table, selected_severity, selected_category
    )
    df_details = load_dq_quarantine_details_data(
        start_date,
        end_date,
        selected_table,
        selected_severity,
        selected_category,
    )

    # Render
    render_dq_kpi_cards(df_kpi)
    render_dq_table_stacked_and_volume_trend(df_summary)
    render_dq_rule_pareto_and_heatmap(df_rules)
    render_dq_quarantine_inspector(df_details)

