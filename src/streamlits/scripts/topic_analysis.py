import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
from streamlits.scripts.utils import init_connection


@st.cache_data
def load_topic_mastery_data():
    try:
        connection=init_connection()
        cursor=connection.cursor()

        query=f"""
            WITH cte_basic as
            (
                SELECT 
                    t.topic_tag as topic_name,
                    s.question_id,
                    YEAR(s.sub_date) as activity_year,
                    s.status_display,
                    q.difficulty
                FROM fact_submission AS s
                JOIN dim_topic as t
                ON s.question_id=t.question_id
                JOIN dim_question as q
                ON s.question_id=q.question_id
            ),cte_topic_difficlty_score as
            (
            SELECT 
                topic_name,
                SUM(CASE WHEN difficulty='Easy' THEN 1 ELSE 0 END) as easy_solved,
                SUM(CASE WHEN difficulty='Medium' THEN 1 ELSE 0 END) as medium_solved,
                SUM(CASE WHEN difficulty='Hard' THEN 1 ELSE 0 END) as hard_solved,
                COUNT(topic_name) as total_solved
            FROM cte_basic
            WHERE status_display='Accepted'
            GROUP BY topic_name
            ),cte_topic_kpi as
            (
            SELECT 
                activity_year,
                topic_name,
                SUM(CASE WHEN status_display='Accepted' THEN 1 ELSE 0 END) as total_solved,
                SUM(CASE WHEN status_display='Wrong Answer' THEN 1 ELSE 0 END) as wa_count,
                SUM(CASE WHEN status_display='Time Limit Exceeded' THEN 1 ELSE 0 END) as tle_count,
                SUM(CASE WHEN status_display='Runtime Error' THEN 1 ELSE 0 END) as re_count,
                SUM(CASE WHEN status_display='Memory Limit Exceeded' THEN 1 ELSE 0 END) as mle_count,
                COUNT(topic_name) as total_submissions,
                AVG(
                    CASE difficulty
                        WHEN 'Easy' THEN 1.0
                        WHEN 'Medium' THEN 2.0
                        WHEN 'Hard' THEN 3.0
                        ELSE 0.0
                    END
                ) as avg_difficulty_score
            FROM cte_basic
            GROUP BY activity_year,topic_name

            )
            SELECT 
                c2.activity_year,
                c2.topic_name,
                c2.total_solved,
                c2.wa_count,
                c2.tle_count,
                c2.re_count,
                c2.mle_count,
                c2.total_submissions,
                ROUND((c1.easy_solved+2*c1.medium_solved+3*c1.hard_solved)*1.0 / c1.total_solved,2) as avg_difficulty_score
            FROM cte_topic_difficlty_score as c1
            JOIN cte_topic_kpi as c2
            ON c1.topic_name=c2.topic_name
            ORDER BY c2.total_submissions DESC
            """
        cursor.execute(query)
        df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

        cursor.close()
        connection.close()

        return df
    except Exception as e:
        print("=================================")
        print(e)
        return pd.DataFrame()
    
def render_topic_radar_ac_rate_bubble(df):
    st.divider()
    col_radar, col_scatter = st.columns(2, gap="large")

    with col_radar:
        st.markdown("#### 🕸️ Topic Mastery Radar")
        st.caption("Solved volume by selected topics")
        
        # Đóng vòng Radar (Nối điểm cuối về điểm đầu)
        categories = df['topic_name'].tolist()
        values = df['total_solved'].tolist()
        categories.append(categories[0])
        values.append(values[0])
        
        fig_radar = go.Figure(data=go.Scatterpolar(
            r=values,
            theta=categories,
            fill='toself',
            line_color='#26a641'
        ))
        fig_radar.update_layout(
            polar=dict(radialaxis=dict(visible=True, showticklabels=False)),
            showlegend=False,
            margin=dict(t=20, b=20, l=20, r=20),
            height=320
        )
        st.plotly_chart(fig_radar, use_container_width=True)

    with col_scatter:
        st.markdown("#### 🎯 Effort vs Success")
        st.caption("High-effort topics with accuracy rates")
        
        fig_scatter = px.scatter(
            df, 
            x='total_solved', 
            y='acceptance_rate',
            text='topic_name',
            size='total_submissions',
            color='acceptance_rate',
            color_continuous_scale="RdYlGn",
            labels={'total_solved': 'Problem Solved', 'acceptance_rate': 'Accepted Rated %'}
        )
        fig_scatter.update_traces(textposition='top center', marker=dict(line=dict(width=1, color='DarkSlateGrey')))
        fig_scatter.update_layout(height=320, margin=dict(t=20, b=20))
        st.plotly_chart(fig_scatter, use_container_width=True)

def render_topic_distribution_treemap_error_rate_stacked(df):
    st.markdown("<br>", unsafe_allow_html=True)
    col_tree, col_error = st.columns(2, gap="large")

    with col_tree:
        st.markdown("#### 🧱 Topic Distribution (Treemap)")
        st.caption("Size: Practice Volume | Color: Average Difficulty")
        
        fig_tree = px.treemap(
            df, 
            path=[px.Constant("Topic Name"), 'topic_name'], 
            values='total_solved',
            color='avg_difficulty_score',
            color_continuous_scale='Blues',
            labels={'avg_difficulty_score': 'Độ khó TB'}
        )
        fig_tree.update_layout(margin=dict(t=20, b=20, l=10, r=10), height=350)
        st.plotly_chart(fig_tree, use_container_width=True)

    with col_error:
        st.markdown("#### 🚨 Error Anatomy")
        st.caption("Error type distribution prior to acceptance.")
        
        df_errors = df.melt(
            id_vars=['topic_name'], 
            value_vars=['wa_count', 'tle_count', 'mle_count', 're_count'],
            var_name='error_type', 
            value_name='count'
        )
        
        error_map = {'wa_count': 'Wrong Answer', 'tle_count': 'Time Limit', 'mle_count': 'Memory Limit', 're_count': 'Runtime Error'}
        df_errors['error_type'] = df_errors['error_type'].map(error_map)
        
        fig_error = px.bar(
            df_errors, 
            x='topic_name', 
            y='count', 
            color='error_type',
            barmode='stack', 
            color_discrete_map={'Wrong Answer': '#ff375f', 'Time Limit': '#ffc01e', 'Memory Limit': '#8e44ad', 'Runtime Error': '#e67e22'},
            labels={'topic_name': 'Topic', 'count': 'Rate %', 'error_type': 'Error Types'}
        )
        fig_error.update_layout(barmode='stack', margin=dict(t=20, b=20), height=350, legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1))
        st.plotly_chart(fig_error, use_container_width=True)

def render_topic_analysis_dashboard():
    # Load data
    df = load_topic_mastery_data()

    # Filter
    st.markdown("### 🧩 Topic Analysis Dashboard")
    st.caption("In-depth algorithmic proficiency diagnosis and error analysis by knowledge area")

    col_yr,col_mo=st.columns([1,4])
    with col_yr:
        available_years = sorted(df['activity_year'].unique().tolist(), reverse=True)
        selected_year = st.selectbox("📅 Year:", options=available_years, key="selectbox_topic_year")
        
        df_yr = df[df['activity_year'] == selected_year].copy()
        df_yr['acceptance_rate'] = (df_yr['total_solved'] / df_yr['total_submissions']) * 100

    with col_mo:
        all_topics = df_yr['topic_name'].unique().tolist()
        default_topics = all_topics[:5] if len(all_topics) >= 5 else all_topics
        
        selected_topics = st.multiselect(
            "📌 Topics:",
            options=all_topics,
            default=default_topics,
            max_selections=6
        )

    if len(selected_topics) < 3:
        st.warning("⚠️ Please select at least 3 topics to optimize the chart display")
        return
    df_plot = df_yr[df_yr['topic_name'].isin(selected_topics)].copy()

    # Display
    render_topic_radar_ac_rate_bubble(df_plot)
    render_topic_distribution_treemap_error_rate_stacked(df_plot)

