import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
from streamlits.scripts.utils import init_connection
@st.cache_data
def load_rating_data():
    try:           
        connection = init_connection()
        cursor= connection.cursor()
        query ="""
            SELECT 
                c.contest_title as contest_id,
                c.start_time as contest_date,
                SUM(credit) as rating_score
            FROM dim_contest as c
            LEFT JOIN 
            (
                SELECT 
                    DISTINCT question_id
                FROM fact_submission
                WHERE status_display='Accepted'
            ) as s
            ON s.question_id = c.question_id
            WHERE s.question_id is not null
            GROUP BY c.contest_title, c.start_time
            ORDER BY c.start_time
            """
        cursor.execute(query)
        df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

        cursor.close()
        connection.close()
        return df
    except Exception as e:
        st.warning(e)
        return pd.DataFrame()
@st.cache_data
def load_difficulty_data():
    try:
        connection = init_connection()
        cursor= connection.cursor()

        query ="""
                SELECT 
                    c.difficulty as question_level,
                    COUNT(c.question_id) as solved_count
                FROM dim_contest as c
                LEFT JOIN 
                (
                    SELECT 
                        DISTINCT question_id
                    FROM fact_submission
                    WHERE status_display='Accepted'
                ) as s
                ON s.question_id = c.question_id
                where s.question_id is not null
                GROUP BY c.difficulty 
                ORDER BY COUNT(c.question_id) DESC
            """
        cursor.execute(query)
        df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])
        cursor.close()
        connection.close()
        return df
    except Exception as e:
        st.warning(e)
        return pd.DataFrame()
@st.cache_data
def load_error_data():
    try:

        connection = init_connection()
        cursor= connection.cursor()

        query ="""
            WITH cte_contest as
            (
            SELECT 
                contest_title,
                question_id,
                CONCAT('Q',ROW_NUMBER() OVER(PARTITION BY contest_id ORDER BY credit)) as question_level
            FROM dim_contest )
            SELECT 
                c.question_level,
                SUM(CASE WHEN s.status_display='Wrong Answer' THEN 1 ELSE 0 END) AS wa_count,
                SUM(CASE WHEN s.status_display='Time Limit Exceeded' THEN 1 ELSE 0 END) AS tle_count,
                SUM(CASE WHEN s.status_display='Runtime Error' THEN 1 ELSE 0 END) AS re_count

            FROM cte_contest as c
            LEFT JOIN fact_submission as s
            ON c.question_id=s.question_id
            GROUP BY c.question_level
            ORDER BY question_level 
            LIMIT 4
            """
        cursor.execute(query)
        df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

        cursor.close()
        connection.close()

        return df
    except Exception as e:
        st.warning(e)
        return pd.DataFrame()

def render_rating_progression_vs_funnel(df_rating,df_diff):
    st.divider()
    col_rating, col_funnel = st.columns([1.5, 1], gap="large")

    with col_rating:
        st.markdown("#### 📈 Rating Progression")        
        items_per_page = 6
        total_items = len(df_rating)
        total_pages = (total_items + items_per_page - 1) // items_per_page 
        
        page_options = [f"Page {i+1}" for i in range(total_pages)]
        selected_page_str = st.selectbox(
            "Display Contest:", 
            options=page_options,
            label_visibility="collapsed"
        )
        selected_page_idx = page_options.index(selected_page_str)
        start_idx = selected_page_idx * items_per_page
        end_idx = start_idx + items_per_page
        df_filtered_rating = df_rating.iloc[start_idx:end_idx]
        
        fig_line = go.Figure()
        fig_line.add_hrect(y0=10, y1=20, fillcolor="rgba(38, 166, 65, 0.1)", opacity=1, line_width=0, annotation_text="Knight", annotation_position="top left")
        fig_line.add_hrect(y0=21, y1=30, fillcolor="rgba(255, 55, 95, 0.1)", opacity=1, line_width=0, annotation_text="Guardian", annotation_position="top left")
        
        fig_line.add_trace(go.Scatter(
            x=df_filtered_rating['contest_id'], 
            y=df_filtered_rating['rating_score'],
            mode='lines+markers+text',
            text=df_filtered_rating['rating_score'],
            textposition="top center",
            line=dict(color='#007aff', width=3),
            marker=dict(size=8)
        ))
        
        fig_line.update_layout(
            height=350, 
            margin=dict(t=20, b=20), 
            hovermode="x unified", 
            yaxis_title="Rating Credit", 
            xaxis_title="",
            yaxis=dict(range=[0, 30]) 
        )
        st.plotly_chart(fig_line, use_container_width=True)
    with col_funnel:
        st.markdown("#### 🌪️ Difficulty Solved")        
        fig_funnel = px.funnel(
            df_diff, x='solved_count', y='question_level',
            labels={'solved_count': 'Solved', 'question_level': 'Question'},
            color_discrete_sequence=['#8e44ad']
        )
        fig_funnel.update_layout(height=350, margin=dict(t=20, b=20, l=10, r=10))
        st.plotly_chart(fig_funnel, use_container_width=True)

def render_penalty_anatomy(df_error):
    st.markdown("#### 🚨 Types of Error Distribution")
    df_melted = df_error.melt(
        id_vars=['question_level'], value_vars=['wa_count', 'tle_count', 're_count'],
        var_name='penalty_type', value_name='count'
    )
    df_melted['percent'] = df_melted.groupby('question_level')['count'].transform(lambda x: (x / x.sum()) * 100)
    penalty_map = {'wa_count': 'Wrong Answer', 'tle_count': 'Time Limit', 're_count': 'Runtime Error'}
    df_melted['penalty_type'] = df_melted['penalty_type'].map(penalty_map)
    fig_penalty = px.bar(
        df_melted, 
        x='question_level', 
        y='percent', 
        color='penalty_type',
        text_auto='.1f',
        color_discrete_map={'Wrong Answer': '#ff375f', 'Time Limit': '#ffc01e', 'Runtime Error': '#8e44ad'},
        labels={'question_level': 'Question', 'percent': 'Percent %', 'penalty_type': 'Error'}
    )
    fig_penalty.update_layout(
        barmode='stack', 
        height=350, 
        margin=dict(t=20, b=20), 
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
    )
    st.plotly_chart(fig_penalty, use_container_width=True)

def render_contest_analysis_dashboard():
    st.markdown("### 🏆 Contest Analysis")
    st.caption("Data overview: Analyzing user attempts and performance in the contest")
    
    # Init
    df_rating=load_rating_data()
    df_diff=load_difficulty_data()
    df_error=load_error_data()

    # Display 
    render_rating_progression_vs_funnel(df_rating,df_diff)
    render_penalty_anatomy(df_error)