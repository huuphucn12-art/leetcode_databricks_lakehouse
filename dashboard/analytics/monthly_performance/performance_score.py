import pandas as pd
import plotly.express as px
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_score_data(year):
    df = pd.DataFrame({
        'activity_year': pd.Series(dtype='int16'),
        'activity_month': pd.Series(dtype='int8')
    })

    try:
        conn = get_connection_for_analysis()
        params = {"year": year}
        with conn.cursor() as cursor:
            query="""
                WITH cte_monthly_overall AS
                (
                    SELECT 
                        year(sub_date) as activity_year,
                        month(sub_date) as activity_month,
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" and difficulty = "Easy" THEN question_id END) as easy_count,
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" and difficulty = "Medium" THEN question_id END) as medium_count,
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" and difficulty = "Hard" THEN question_id END) as hard_count,
                        COUNT(CASE WHEN status_display != "Accepted" THEN question_id END) as failed_attempt,
                        COUNT(DISTINCT day(sub_date)) as active_day 
                    FROM mart_submission_difficulty
                    WHERE year(sub_date) = :year
                    GROUP BY activity_year,activity_month
                )
                SELECT 
                    activity_year,
                    activity_month,
                    easy_count+3*medium_count+5*hard_count-0.5*failed_attempt + 2*active_day as performance_score,
                    CASE 
                        WHEN easy_count+3*medium_count+5*hard_count-0.5*failed_attempt + 2*active_day > AVG(easy_count+3*medium_count+5*hard_count-0.5*failed_attempt + 2*active_day)OVER() THEN 1
                        ELSE 0
                    END is_above_avg,
                    easy_count,
                    medium_count,
                    hard_count,
                    failed_attempt
                FROM cte_monthly_overall
                ORDER BY activity_year,activity_month
                """

            cursor.execute(query, parameters=params)
            df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])
            df["performance_score"]=df["performance_score"].astype(float)

    except Exception as e:
        st.error(title="Get error while execute load_score_data", icon="🚨", body="")
    return df


def render_preformance_score_area(df_score):
    st.divider()
    with st.container(border=True):
        st.markdown("#### 🏆 Performance Score")
        st.caption("A comprehensive assessment index based on assignment difficulty, submission optimization, and discipline")
        if not df_score.empty:
            avg_score = df_score['performance_score'].mean()

            min_x = df_score['activity_month'].min()
            max_x = df_score['activity_month'].max()
            fig_score = px.area(
                df_score, 
                x='activity_month', 
                y='performance_score',
                markers=True,
                labels={'activity_month': 'Month', 'performance_score': 'Performance Score'}
            )
            fig_score.update_traces(
                line_color='#26a641', 
                fillcolor='rgba(38, 166, 65, 0.2)', 
                line_width=3,
                marker=dict(size=8, color='#006d32')
            )
            
            fig_score.add_hline(
                y=avg_score, 
                line_dash="dash", 
                line_color="#ffc01e", 
                annotation_text=f"Avarage Year: {avg_score:.1f}", 
                annotation_position="bottom right"
            )
            fig_score.update_layout(
                xaxis=dict(
                    tickmode='linear', 
                    dtick=1, 
                    showgrid=False,
                    range=[min_x - 0.05, max_x + 0.05]
                ),
                yaxis=dict(showgrid=True, gridcolor='rgba(200,200,200,0.1)'),
                plot_bgcolor='rgba(0,0,0,0)',
                margin=dict(t=20, b=10, l=10, r=20),
                height=300
            )
            st.plotly_chart(fig_score, width='stretch')
        else:
            st.warning("No data")
