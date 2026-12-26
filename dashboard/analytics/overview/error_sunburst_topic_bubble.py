from datetime import datetime

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_topic_data(year):
    df = pd.DataFrame({'activity_year': pd.Series(dtype='int16')})
    try:
        params = {"year":year}
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query="""
                SELECT 
                    YEAR(sub_date) as activity_year,
                    MONTH(sub_date) as activity_month,
                    topic_tag as topic_name,
                    SUM(CASE WHEN status_display = "Accepted" THEN 1 ELSE 0 END) AS solved_count
                FROM mart_submission_topic
                WHERE YEAR(sub_date) = :year 
                GROUP BY activity_year,activity_month,topic_tag
                HAVING topic_tag IS NOT NULL
                ORDER BY activity_year DESC,activity_month ASC, solved_count DESC
            """
            cursor.execute(query, parameters=params)
            df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])
    except Exception as e:
        st.error(title="Get error while execute load_topic_data", icon="🚨", body="")
    return df

@st.cache_data(ttl=300)
def load_error_data(year):
    df = pd.DataFrame({'activity_year': pd.Series(dtype='int16')})

    try:
        params = {"year":year}
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query="""
                SELECT 
                    YEAR(sub_date) as activity_year,
                    difficulty,
                    SUM(CASE WHEN status_display='Accepted' THEN 1 ELSE 0 END) as total_accepted,
                    SUM(CASE WHEN status_display='Wrong Answer' THEN 1 ELSE 0 END) as wa_count,
                    SUM(CASE WHEN status_display='Time Limit Exceeded' THEN 1 ELSE 0 END) as tle_count,
                    SUM(CASE WHEN status_display='Runtime Error' THEN 1 ELSE 0 END) as re_count,
                    COUNT(*) AS total_submissions
                FROM mart_submission_difficulty
                WHERE YEAR(sub_date) = :year 
                GROUP BY activity_year, difficulty
                ORDER BY activity_year DESC, difficulty
            """

            cursor.execute(query, parameters=params)
            df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

    except Exception as e:
        st.error(title="Get error while execute load_error_data", icon="🚨", body="")
    return df

def render_error_sunburst_topic_bubble(df_error,df_topic):
    st.divider()
    col_sun,col_bubble=st.columns([1,2])

    with col_sun:    
        with st.container(border=True):
            st.markdown("#### 🎯 Error Distribution")
            st.caption("Proportion of errors by difficulty level")

            if not df_error.empty:
                color_map = {'Easy': '#00b8a3', 'Medium': '#ffc01e', 'Hard': '#ff375f'}
                df_melted = df_error.melt(
                    id_vars=['difficulty'], 
                    value_vars=['wa_count', 'tle_count', 're_count'],
                    var_name='error_type', 
                    value_name='count'
                )
                error_name_map = {'wa_count': 'Wrong Answer', 'tle_count': 'Time Limit', 're_count': 'Runtime Error'}
                df_melted['error_type'] = df_melted['error_type'].map(error_name_map)
                
                fig_sunburst = px.sunburst(
                    df_melted, 
                    path=['difficulty', 'error_type'], 
                    values='count',
                    color='difficulty',
                    color_discrete_map=color_map
                )
                fig_sunburst.update_layout(margin=dict(t=20, l=20, r=20, b=20), height=350)
                st.plotly_chart(fig_sunburst, width='stretch')
            else:
                st.warning(title="No data",body="")


    with col_bubble:
        with st.container(border=True):
            col_info, col_filter = st.columns([1, 2.5])
            with col_info:
                st.markdown("#### 🫧 Topic Focus")
                st.caption("Bubble size represents practice intensity")

            if df_topic.empty or "topic_name" not in df_topic.columns:
                st.warning("No data")
                return

            all_topics = df_topic["topic_name"].unique().tolist()
            with col_filter:
                selected_topics = st.multiselect(
                    "Topic",
                    options=all_topics,
                    default=all_topics[:5],
                    max_selections=5,
                    key="multiselect_topic_overview",
                )

            if not selected_topics:
                st.warning("Select at least one topic to view the chart")
                return

            df_topic_plot = df_topic[df_topic["topic_name"].isin(selected_topics)]
            df_topic_plot = df_topic_plot[df_topic_plot["solved_count"] > 0]
            if df_topic_plot.empty:
                st.warning("No solved topics available for the selected filters")
                return

            fig_bubble = px.scatter(
                df_topic_plot,
                x="activity_month",
                y="topic_name",
                size="solved_count",
                color="topic_name",
                size_max=35,
                labels={
                    "activity_month": "Month",
                    "topic_name": "Topic",
                    "solved_count": "Count",
                },
                hover_data={"topic_name": False},
            )
            mo_st = df_topic_plot["activity_month"].min() - 0.5
            mo_ed = df_topic_plot["activity_month"].max() + 0.5

            fig_bubble.update_layout(
                xaxis=dict(
                    tickmode="linear",
                    dtick=1,
                    range=[mo_st, mo_ed],
                    showgrid=True,
                    gridcolor="rgba(200,200,200,0.1)",
                ),
                yaxis=dict(
                    showgrid=True,
                    gridcolor="rgba(200,200,200,0.1)",
                    title="",
                ),
                showlegend=False,
                margin=dict(t=20, b=10, l=10, r=20),
                plot_bgcolor="rgba(0,0,0,0)",
                height=350,
            )
            st.plotly_chart(fig_bubble, width="stretch")
