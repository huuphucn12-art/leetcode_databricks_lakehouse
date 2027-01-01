import streamlit as st

from .contest_anatomy import *
from .diff_stack_attempt_line import *
from .error_sunburst_topic_bubble import *
from .overall_metric import *
from .submission_heatmap import *


def render_overview():
    # Filter
    col_title, col_filter = st.columns([5, 1])
    with col_title:
        st.markdown("### Overview")
        st.caption("LeetCode Profile at a Glance")
    with col_filter:
        selected_year = st.selectbox(
            "Year",
            options=[2027,2026,2025],
            index=0,
            key="selectbox_year_overview",
        )

    # Load
    df_overall = load_overall_data()
    df_submission = load_submission_data(selected_year)
    df_error = load_error_data(selected_year)
    df_topic = load_topic_data(selected_year)
    df_difficulty = load_difficulty_data(selected_year)
    df_attempt = load_attempt_data(selected_year)
    df_contest_status = load_contest_status_data()

    # Render
    render_overall_metric(df_overall)
    render_submission_heatmap(df_submission)
    render_error_sunburst_topic_bubble(df_error, df_topic)
    render_difficulty_distribution_stack_average_attempt_line(df_difficulty, df_attempt)
    render_contest_status_anatomy(df_contest_status)

