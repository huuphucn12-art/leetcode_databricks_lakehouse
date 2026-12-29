import streamlit as st
from data_quality_monitoring import render_data_quality_monitoring_dashboard

st.set_page_config(
    page_title="Data Quality Monitoring App",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

def render_dashboard():
    st.title("🛡️ Data Quality Monitoring Dashboard")
    st.caption("Pipeline: Bronze ➔ DQX Check ➔ Silver (Valid) & Quarantine (Invalid)")

    render_data_quality_monitoring_dashboard()

if __name__ == "__main__":
    render_dashboard()
