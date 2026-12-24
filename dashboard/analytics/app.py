import streamlit as st
from monthly_performance import render_monthly_performance_dashboard
from overview import render_overview
from topic_analysis import render_topic_analysis_dashboard


st.set_page_config(
    page_title="LeetCode Analytics App",
    page_icon="🚀",
    layout="wide",
    initial_sidebar_state="expanded",
)

def render_dashboard():
    st.title("🚀 LeetCode Analytics Dashboard")
    tabs = st.tabs(["Overview", "Monthly performance", "Topic analysis"])
    with tabs[0]:
        render_overview()
    with tabs[1]:
        render_monthly_performance_dashboard()
    with tabs[2]:
        render_topic_analysis_dashboard()

if __name__ == "__main__":
    render_dashboard()
