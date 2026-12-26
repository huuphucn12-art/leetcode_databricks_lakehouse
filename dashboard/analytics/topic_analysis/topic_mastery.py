import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_topic_mastery_data(year):
    df = pd.DataFrame(
        {
            "activity_year": pd.Series(dtype="int16"),
            "topic_name": pd.Series(dtype="string"),
        }
    )
    try:
        conn = get_connection_for_analysis()
        params = {"year": year}
        with conn.cursor() as cursor:
            query = f"""
                WITH cte_topic_analysis AS
                (
                    SELECT 
                        year(sub_date) as activity_year,
                        topic_tag as topic_name,
                        COUNT(question_id) as total_submissions,
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" THEN question_id END) as total_solved,
                        ROUND(COUNT(CASE WHEN status_display = "Wrong Answer" THEN question_id END)*100.0 / total_submissions,2) as wa_rate,
                        ROUND(COUNT(CASE WHEN status_display = "Time Limit Exceeded" THEN question_id END)*100.0 / total_submissions,2) as tle_rate,
                        ROUND(COUNT(CASE WHEN status_display = "Memory Limit Exceeded" THEN question_id END)*100.0 / total_submissions,2) as mle_rate,
                        ROUND(COUNT(CASE WHEN status_display = "Runtime Error" THEN question_id END)*100.0 / total_submissions,2) as re_rate,

                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" AND difficulty = "Easy" THEN question_id END) as easy_solved,
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" AND difficulty = "Medium" THEN question_id END) as medium_solved,
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" AND difficulty = "Hard" THEN question_id END) as hard_solved,
                        ROUND(total_solved*100.0 / total_submissions,2) AS acceptance_rate,
                        coalesce(ROUND(try_divide((easy_solved+2*medium_solved+3*hard_solved)*1.0, total_solved),2),0.0) AS avg_difficulty_score
                    FROM mart_submission_topic
                    WHERE topic_tag IS NOT NULL AND year(sub_date) = :year
                    GROUP BY activity_year,topic_name
                )
                SELECT 
                    activity_year,topic_name,
                    total_solved,wa_rate,
                    tle_rate,mle_rate,
                    re_rate,total_submissions,
                    avg_difficulty_score,acceptance_rate
                FROM cte_topic_analysis
                ORDER BY total_submissions DESC
            """
            cursor.execute(query, parameters= params)
            df = pd.DataFrame(
                cursor.fetchall(), columns=[desc[0] for desc in cursor.description]
            )
    except Exception as e:
        st.error(
            title="Get error while execute load_topic_mastery_data", icon="🚨", body=""
        )
    return df


def render_topic_radar_ac_rate_bubble(df):
    st.divider()
    col_radar, col_scatter = st.columns(2)

    with col_radar:
        with st.container(border=True):
            st.markdown("#### 🕸️ Topic Mastery Radar")
            st.caption("Solved volume by selected topics")

            if not df.empty:
                # Đóng vòng Radar (Nối điểm cuối về điểm đầu)
                categories = df["topic_name"].tolist()
                values = df["total_solved"].tolist()
                categories.append(categories[0])
                values.append(values[0])

                fig_radar = go.Figure(
                    data=go.Scatterpolar(
                        r=values, theta=categories, fill="toself", line_color="#26a641"
                    )
                )
                fig_radar.update_layout(
                    polar=dict(radialaxis=dict(visible=True, showticklabels=False)),
                    showlegend=False,
                    margin=dict(t=20, b=20, l=20, r=20),
                    height=320,
                )
                st.plotly_chart(fig_radar, width="stretch")
            else:
                st.warning("No data")
    with col_scatter:
        with st.container(border=True):
            st.markdown("#### 🎯 Effort vs Success")
            st.caption("High-effort topics with accuracy rates")
            if not df.empty:
                fig_scatter = px.scatter(
                    df,
                    x="total_solved",
                    y="acceptance_rate",
                    text="topic_name",
                    size="total_submissions",
                    color="acceptance_rate",
                    color_continuous_scale="RdYlGn",
                    labels={
                        "total_solved": "Problem Solved",
                        "acceptance_rate": "Accepted Rated %",
                    },
                )
                fig_scatter.update_traces(
                    textposition="top center",
                    marker=dict(line=dict(width=1, color="DarkSlateGrey")),
                )
                fig_scatter.update_layout(height=320, margin=dict(t=20, b=20))
                st.plotly_chart(fig_scatter, width="stretch")
            else:
                st.warning("No data")
