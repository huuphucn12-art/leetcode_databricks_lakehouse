import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_difficulty_data(year):
    df = pd.DataFrame({'activity_year': pd.Series(dtype='int16')})

    try:
        params = {"year":year}
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query="""
                SELECT 
                    YEAR(sub_date) as activity_year,
                    MONTH(sub_date) as activity_month,
                    difficulty,
                    SUM(CASE WHEN status_display = 'Accepted' THEN 1 ELSE 0 END) AS solved_count
                FROM mart_submission_difficulty
                WHERE YEAR(sub_date) = :year 
                GROUP BY activity_year,activity_month,difficulty
                ORDER BY activity_year DESC
            """

            cursor.execute(query, parameters=params)
            df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

    except Exception as e:
        st.error(title="Get error while execute load_difficulty_data", icon="🚨", body="")
    return df

@st.cache_data(ttl=300)
def load_attempt_data(year):
    df = pd.DataFrame({'activity_year': pd.Series(dtype='int16')})

    try:
        params = {"year":year}
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query="""
                SELECT 
                    YEAR(sub_date) as activity_year,
                    MONTH(sub_date) as activity_month,
                    ROUND(SUM(CASE WHEN status_display!= 'Accepted' THEN 1 ELSE 0 END)*1.0 /SUM(CASE WHEN status_display= 'Accepted' THEN 1 ELSE 0 END),2) as avg_failed_attempts
                FROM mart_submission_difficulty
                WHERE YEAR(sub_date) = :year 
                GROUP BY activity_year,activity_month
                ORDER BY activity_year,activity_month
            """
            cursor.execute(query, parameters=params)
            df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])
    except Exception as e:
        st.error(title="Get error while execute load_attempt_data", icon="🚨", body="")
    return df

def render_difficulty_distribution_stack_average_attempt_line(df_diff,df_eff):
    st.divider()
    col_chart1, col_chart2 = st.columns(2)

    with col_chart1:
        with st.container(border=True):
            st.markdown("#### 📊 Difficulty Distribution")
            st.caption("Problem volume by difficulty: Easy/Medium/Hard")

            if not df_diff.empty:
                fig_diff = px.bar(
                    df_diff, 
                    x='activity_month', 
                    y='solved_count', 
                    color='difficulty',
                    color_discrete_map={'Easy': '#00b8a3', 'Medium': '#ffc01e', 'Hard': '#ff375f'},
                    barmode='stack',
                    labels={'activity_month': 'Month', 'solved_count': 'Count'}
                )
                fig_diff.update_layout(xaxis=dict(tickmode='linear', dtick=1), margin=dict(t=20))
                st.plotly_chart(fig_diff, width='stretch')
            else:
                st.warning(title="No data",body="")

    with col_chart2:
        with st.container(border=True):
            st.markdown("#### 📉 Average Failed Attempts")
            st.caption("Average Failed Attempts Before Acceptance")

            if not df_eff.empty:
                fig_eff = px.line(
                    df_eff, 
                    x='activity_month', 
                    y='avg_failed_attempts',
                    markers=True,
                    labels={'activity_month': 'Month', 'avg_failed_attempts': 'Average Failed Attempts'}
                )
                fig_eff.update_traces(line_color='#1a8cff', line_width=3, marker_size=8)
                fig_eff.update_layout(xaxis=dict(tickmode='linear', dtick=1), margin=dict(t=20))
                st.plotly_chart(fig_eff, width='stretch')
            else:
                st.warning(title="No data",body="")
