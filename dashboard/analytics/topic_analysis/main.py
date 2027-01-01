import streamlit as st

from .runtime_memory import *
from .topic_distribution import *
from .topic_mastery import *


def render_topic_analysis_dashboard():
    col_title, col_yr, col_topics = st.columns([3,1,3])
    with col_title:
        st.markdown("### 🧩 Topic Analysis Dashboard")
        st.caption(
            "In-depth algorithmic proficiency diagnosis and error analysis by knowledge area"
        )
    with col_yr:
        selected_year = st.selectbox(
            "📅 Year:",
            options=[2027, 2026, 2025],
            key="selectbox_year_topic_analysis",
        )

    df_gr_topic = load_topic_mastery_data(selected_year)
    df_rm_topic = load_runtime_memory_topic_data(selected_year)

    available_topics = df_gr_topic["topic_name"].dropna().unique().tolist()
    with col_topics:
        selected_topics = st.multiselect(
            "📌 Topics:",
            options=available_topics,
            default=available_topics[:5],
            max_selections=6,
        )

    df_gr_topic_sl = df_gr_topic[df_gr_topic["topic_name"].isin(selected_topics)]
    df_rm_topic_sl = df_rm_topic[df_rm_topic["topic_name"].isin(selected_topics)]

    if len(selected_topics) < 3:
        st.warning("⚠️ Please select at least 3 topics to optimize the chart display")
        return

    render_topic_radar_ac_rate_bubble(df_gr_topic_sl)
    render_topic_distribution_treemap_error_rate_stacked(df_gr_topic_sl)
    render_runtime_memory_topic_scatter(df_rm_topic_sl)
