import streamlit as st
import streamlits.scripts as s

st.set_page_config(
    page_title="LeetCode Analytics App", 
    page_icon="🚀", 
    layout="wide",
    initial_sidebar_state="expanded" 
)

def main():
    st.title("🚀 LeetCode Analytics Dashboard")
    tabs =st.tabs([
        "Overview",
        "Monthly performance",
        "Topic analysis",
        "Submission behavior",
        "Contest analysis"
    ])
    with tabs[0]:
        s.render_overview()
    with tabs[1]:
        s.render_monthly_performance_dashboard()
    with tabs[2]:
        s.render_topic_analysis_dashboard()
    with tabs[3]:
        s.render_submission_behavior_dashboard()
    with tabs[4]:
        s.render_contest_analysis_dashboard()
        
if __name__=="__main__":
    main()