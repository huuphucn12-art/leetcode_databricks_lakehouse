import streamlit as st

from .runtime_memory import *
from .topic_distribution import *
from .topic_mastery import *


def render_topic_analysis_dashboard():
    df_gr_topic = load_topic_mastery_data()
    df_rm_topic = load_runtime_memory_topic_data()

    st.markdown("### 🧩 Topic Analysis Dashboard")
    st.caption(
        "In-depth algorithmic proficiency diagnosis and error analysis by knowledge area"
    )

    if df_gr_topic.empty or df_gr_topic["activity_year"].dropna().empty:
        st.info("No data available")
        return

    available_years = sorted(
        df_gr_topic["activity_year"].dropna().unique().tolist(), reverse=True
    )
    col_yr, col_topics = st.columns([1, 4])
    with col_yr:
        selected_year = st.selectbox(
            "📅 Year:",
            options=available_years,
            key="selectbox_year_topic_analysis",
        )

    df_gr_topic_yr = df_gr_topic[df_gr_topic["activity_year"] == selected_year]
    available_topics = df_gr_topic_yr["topic_name"].dropna().unique().tolist()
    if not available_topics:
        st.info("No topics available for the selected year")
        return

    default_topics = available_topics[:5]
    with col_topics:
        selected_topics = st.multiselect(
            "📌 Topics:",
            options=available_topics,
            default=default_topics,
            max_selections=6,
        )

    df_topic_yr_sl = df_gr_topic_yr[
        df_gr_topic_yr["topic_name"].isin(selected_topics)
    ]
    df_rm_topic_sl = df_rm_topic[df_rm_topic["topic_name"].isin(selected_topics)]

    if len(selected_topics) < 3:
        st.warning("⚠️ Please select at least 3 topics to optimize the chart display")
        return

    render_topic_radar_ac_rate_bubble(df_topic_yr_sl)
    render_topic_distribution_treemap_error_rate_stacked(df_topic_yr_sl)
    render_runtime_memory_topic_scatter(df_rm_topic_sl)
