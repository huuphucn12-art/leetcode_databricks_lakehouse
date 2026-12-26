import pandas as pd
import plotly.express as px
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_runtime_memory_topic_data(year):
    df = pd.DataFrame({"topic_name": pd.Series(dtype="string")})
    try:
        conn = get_connection_for_analysis()
        params = {"year": year}
        with conn.cursor() as cursor:
            query = """
                SELECT 
                    sub_id as submission_id,
                    question_title,
                    topic_tag as topic_name, 
                    runtime_ms,
                    memory_mb
                FROM mart_submission_topic
                WHERE topic_tag is not NULL AND status_display = "Accepted" AND YEAR(sub_date) = :year     
            """

            cursor.execute(query, parameters= params)
            df = pd.DataFrame(
                cursor.fetchall(), columns=[desc[0] for desc in cursor.description]
            )

    except Exception as e:
        st.error(
            title="Get error while execute load_runtime_memory_topic_data",
            icon="🚨",
            body="",
        )
    return df


def render_runtime_memory_topic_scatter(df_topic):
    st.divider()
    with st.container(border=True):
        st.markdown("#### ⚖️ Runtime vs Memory")
        st.caption("Runtime vs Memory Consumption across Paradigms & Data Structures")
        if not df_topic.empty:
            fig_scatter = px.scatter(
                df_topic,
                x="memory_mb",
                y="runtime_ms",
                color="topic_name",
                hover_data=["question_title"],
                opacity=0.7,
                labels={
                    "memory_mb": "Memory (MB) ",
                    "runtime_ms": "Runtime (ms) ",
                    "question_title": "Question ",
                },
            )
            fig_scatter.update_layout(
                height=350,
                margin=dict(t=20, b=20),
                legend=dict(
                    orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1
                ),
            )
            st.plotly_chart(fig_scatter, width="stretch")
        else:
            st.warning("No data")
