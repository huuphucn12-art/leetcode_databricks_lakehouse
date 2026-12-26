import pandas as pd
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_overall_data():
    df = pd.DataFrame({'activity_year': pd.Series(dtype='int16'),})

    try:
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query="""
                WITH cte_submission_information AS
                (
                    SELECT 
                        question_id,
                        sub_date,
                        status_display,
                        difficulty
                    FROM mart_submission_difficulty
                )
                ,cte_streak_information 
                (
                    SELECT 
                        sub_date,
                        gap,
                        COUNT(gap) OVER(PARTITION BY gap) as streak
                    FROM (
                        SELECT sub_date, unix_date(sub_date) - row_number()OVER(ORDER BY sub_date) as gap
                        FROM (SELECT DISTINCT sub_date FROM cte_submission_information WHERE status_display = "Accepted")
                    ) as t
                )
                ,cte_accept_difficulty 
                (
                    SELECT 
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" THEN question_id END) as total_solved,
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" AND difficulty = "Easy" THEN question_id END) as easy_solved,
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" AND difficulty = "Medium" THEN question_id END) as medium_solved,
                        COUNT(DISTINCT CASE WHEN status_display = "Accepted" AND difficulty = "Hard" THEN question_id END) as hard_solved
                    FROM cte_submission_information

                )
                ,cte_submit_overall 
                (
                    SELECT 

                        COUNT(question_id) as total_submissions,
                        COUNT(CASE WHEN status_display = "Accepted" THEN question_id END) as accepted_submissions,
                        COUNT(CASE WHEN difficulty = "Easy" THEN question_id END) as total_easy_question,
                        COUNT(CASE WHEN difficulty = "Medium" THEN question_id END) as total_medium_question,
                        COUNT(CASE WHEN difficulty = "Hard" THEN question_id END) as total_hard_question
                    FROM cte_submission_information
                )
                ,cte_current_streak
                (
                    SELECT 
                        coalesce(SUM(DISTINCT streak),0) as current_streak
                    FROM cte_streak_information 
                    WHERE sub_date IN (date_sub(GETDATE(),1), GETDATE()) 
                )
                ,cte_longest_streak
                (
                    SELECT MAX(streak) as longest_streak FROM cte_streak_information
                )
                ,cte_contest_participate
                (
                    SELECT COUNT(DISTINCT CASE WHEN status_display = "Accepted" THEN contest_title END) as contests_participated
                    FROM mart_submission_contest
                )
                ,cte_main_language 
                (
                    SELECT  
                        language
                    FROM dim_submission
                    GROUP BY language
                    ORDER BY COUNT(*) DESC
                    LIMIT 1
                )
                SELECT *
                FROM cte_accept_difficulty
                CROSS JOIN cte_submit_overall
                CROSS JOIN cte_current_streak
                CROSS JOIN cte_longest_streak
                CROSS JOIN cte_contest_participate
                CROSS JOIN cte_main_language
            """

            cursor.execute(query)
            df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

    except Exception as e:
        st.error(title="Get error while execute load_overall_data", icon="🚨", body="")
        st.error(e)
    return df


def render_overall_metric(df_overall):
    st.divider()
    if not df_overall.empty:
        ac_rate = (df_overall['accepted_submissions'] / df_overall['total_submissions']) * 100

        col1, col2, col3, col4, col5 = st.columns(5)
        col1.metric("✅ Total Solved", df_overall['total_solved'], border=True)
        col2.metric("🎯 Accepted Rate", f"{ac_rate.iloc[0]:.1f}%", border=True)
        col4.metric("👑 Longest Streak", df_overall['longest_streak'],border=True)
        col5.metric("🏆 Contests", df_overall['contests_participated'],border=True)

        if df_overall["current_streak"].iloc[0] == 0:
            col3.metric("⚡ Current Streak",value= f"{df_overall['current_streak'].iloc[0]} ❄️", border= True)
        else:
            col3.metric("⚡ Current Streak",value= f"{df_overall['current_streak'].iloc[0]} 🔥", border= True)
    else:
        st.warning(title="No data",body="")
