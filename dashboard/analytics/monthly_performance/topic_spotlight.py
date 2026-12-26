import pandas as pd
import plotly.express as px
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_topic_spotlight(year, month):
    df = pd.DataFrame({
        'activity_year': pd.Series(dtype='int16'),
        'activity_month': pd.Series(dtype='int8')
    })

    try:
        conn = get_connection_for_analysis()
        params = {"year": year, "month": month}
        with conn.cursor() as cursor:
            query="""
                SELECT
                    YEAR(sub_date) as activity_year,
                    MONTH(sub_date) as activity_month,
                    topic_tag as topic_name,
                    COUNT(DISTINCT CASE WHEN status_display = "Accepted" THEN question_id END) as solved_count,
                    ROUND(solved_count*100.0 / COUNT(*),2) as accuracy_rate
                FROM mart_submission_topic
                WHERE year(sub_date) = :year AND month(sub_date) = :month
                GROUP BY activity_year,activity_month,topic_name
                ORDER BY solved_count DESC, accuracy_rate DESC
                LIMIT 10
            """
            cursor.execute(query, parameters=params)
            df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

    except Exception as e:
        st.error(title="Get error while execute load_topic_spotlight", icon="🚨", body="")
    return df


def render_topic_bubble(df_topic):
    st.divider()
    with st.container(border=True):
        st.markdown("#### 🫧 Core Topic Landscape")
        st.caption("Acceptance Rate of Top-Submitted Topics")

        if not df_topic.empty:
            fig_bubble = px.scatter(
                df_topic,
                x='topic_name',
                y='accuracy_rate',
                size='solved_count',
                color='topic_name',
                size_max=45,
                labels={'topic_name': 'Topic', 'accuracy_rate': 'Accepted Rate %', 'solved_count': 'Solved'},
            )
            fig_bubble.update_layout(
                yaxis=dict(title="Accepted Rate %"),
                xaxis=dict(title=""),
                showlegend=False,
                margin=dict(t=10, b=20),
                height=350
            )
            st.plotly_chart(fig_bubble, width='stretch')
        else:
            st.warning("No data")
