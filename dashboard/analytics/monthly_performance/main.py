import streamlit as st
from datetime import date
from .performance_score import *
from .practice_pace import *
from .topic_spotlight import *

current_year = date.today().year
current_month = date.today().month

def render_monthly_performance_dashboard():
    col_title, col_yr, col_mo = st.columns([3, 1, 1])
    with col_title:
        st.markdown("### 📈 Monthly Performance")
        st.caption(
            "Track progress, performance, and shifting learning focus month over month"
        )

    # Filter
    with col_yr:
        selected_year = st.selectbox(
            "Year:",
            options=[2027,2026,2025],
            index=0,
            key="selectbox_year_monthly_performance",
        )
    with col_mo:
        selected_month = st.selectbox(
            "Month:",
            options=list(range(current_month ,0,-1)) if selected_year == current_year else list(range(12, -1,-1)),
            index=0,
            key="selectbox_month_monthly_performance",
        )

    # Load
    df_score = load_score_data(selected_year)
    df_pace = load_daily_pace(selected_year, selected_month)
    df_topic = load_topic_spotlight(selected_year, selected_month)
    df_daily = load_daily_challenge_data(selected_year, selected_month)

    # Render
    render_preformance_score_area(df_score)
    render_practice_pace_barline_daily_challenge_calender(
        df_pace, df_daily, selected_year, selected_month
    )
    render_topic_bubble(df_topic)
