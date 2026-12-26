import pandas as pd
import plotly.express as px
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_contest_status_data():
    df = pd.DataFrame()
    try:
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:

            query = """
                WITH cte_contest_overall AS
                (
                    SELECT 
                        contest_title,
                        CONCAT("Q",dense_rank() OVER(PARTITION BY contest_title ORDER BY credit,question_id)) question_level,
                        status_display
                    FROM mart_submission_contest
                )
                SELECT 
                    question_level,
                    status_display,
                    COUNT(*) as count,
                    ROUND(count*100.0 / SUM(COUNT(*)) OVER(PARTITION BY question_level),2) AS percent
                FROM cte_contest_overall
                WHERE status_display IN ('Accepted','Wrong Answer','Time Limit Exceeded','Runtime Error')
                GROUP BY question_level,status_display
            """
            cursor.execute(query)
            df = pd.DataFrame(
                cursor.fetchall(), columns=[desc[0] for desc in cursor.description]
            )
    except Exception as e:
        st.error(
            title="Get error while execute load_contest_status_data", icon="🚨", body=""
        )
    return df 

def render_contest_status_anatomy(df_contest_status):
    st.divider()
    with st.container(border=True):
        st.markdown("#### 🚨 Contest Question Status")
        st.caption("Analyzing user attempts and performance in the contest")
        if not df_contest_status.empty:
            fig_penalty = px.bar(
                df_contest_status,
                x="question_level",
                y="percent",
                color="status_display",
                text_auto=".1f",
                color_discrete_map={
                    "Accepted": "#33CCFF",
                    "Wrong Answer": "#ff375f",
                    "Time Limit": "#ffc01e",
                    "Runtime Error": "#8e44ad",
                },
                labels={
                    "question_level": "Question",
                    "percent": "Percent %",
                    "status_display": "Status Display",
                },
            )
            fig_penalty.update_layout(
                barmode="stack",
                height=350,
                margin=dict(t=20, b=20),
                legend=dict(
                    orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1
                ),
            )
            st.plotly_chart(fig_penalty, width="stretch")
        else:
            st.warning("No data")
