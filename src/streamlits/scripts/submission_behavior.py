import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from streamlits.scripts.utils import init_connection

@st.cache_data
def load_general_data():
    try:
        connection=init_connection()
        cursor=connection.cursor()

        query="""
                WITH cte_basic as
                (
                SELECT 
                    q.question_title as problem_name,
                    CAST(LEFT(s.runtime,LEN(runtime)-3) as float) as runtime_ms,
                    CASE WHEN s.memory='0.0B' THEN 0 ELSE CAST(LEFT(s.memory,LEN(s.memory)-3) as float) END AS  memory_mb,
                    ROW_NUMBER() OVER(PARTITION BY s.question_id ORDER BY s.timestamp) as submission_sequence,
                    COUNT(*) OVER(PARTITION BY s.question_id) as count 
                FROM fact_submission as s
                JOIN dim_question AS q
                ON s.question_id=q.question_id
                WHERE s.status_display='Accepted'
                )
                SELECT 
                    problem_name,
                    runtime_ms,
                    memory_mb,
                    submission_sequence
                FROM cte_basic
                ORDER BY count DESC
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

@st.cache_data
def load_topic_data():
    try:
        connection=init_connection()
        cursor=connection.cursor()

        query="""
                SELECT 
                    s.sub_id as submission_id,
                    t.topic_tag as topic_name,
                    CAST(LEFT(s.runtime,LEN(runtime)-3) as float) as runtime_ms,
                    CASE WHEN s.memory='0.0B' THEN 0 ELSE CAST(LEFT(s.memory,LEN(s.memory)-3) as float) END AS  memory_mb,
                    COUNT(*) OVER(PARTITION BY t.topic_tag) as count
                FROM fact_submission as s
                JOIN dim_topic as t
                ON s.question_id= t.question_id
                WHERE s.status_display='Accepted' and t.topic_tag is not null
                ORDER BY CAST(LEFT(s.runtime,LEN(runtime)-3) as float) DESC,     CASE WHEN s.memory='0.0B' THEN 0 ELSE CAST(LEFT(s.memory,LEN(s.memory)-3) as float) END DESC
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

def render_runtime_memory_general_line_topic_scatter(df_general,df_topic,selected_question):
    st.divider()
    col_line,col_scatter= st.columns(2)
    with col_line:
        st.markdown("#### 🛤️ Performance Benchmark")
        st.caption(f"Runtime vs. Memory Distribution: {selected_question}")

        # Biểu đồ đa trục Y
        fig_dual = make_subplots(specs=[[{"secondary_y": True}]])

        fig_dual.add_trace(
            go.Scatter(x=df_general['submission_sequence'], y=df_general['runtime_ms'], name="Runtime (ms)", mode='lines+markers', line=dict(color='#ffc01e', width=3)),
            secondary_y=False,
        )
        fig_dual.add_trace(
            go.Scatter(x=df_general['submission_sequence'], y=df_general['memory_mb'], name="Memory (MB)", mode='lines+markers', line=dict(color='#8e44ad', width=3)),
            secondary_y=True,
        )

        fig_dual.update_layout(height=350, margin=dict(t=20, b=20), hovermode="x unified", legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1))
        fig_dual.update_yaxes(title_text="Runtime (ms)", secondary_y=False)
        fig_dual.update_yaxes(title_text="Memory (MB)", secondary_y=True)
        st.plotly_chart(fig_dual, use_container_width=True)
    with col_scatter:
        st.markdown("#### ⚖️ Runtime vs Memory by Topic")
        st.caption("Runtime vs Memory Consumption across Paradigms & Data Structures")
        
        fig_scatter = px.scatter(
            df_topic, x='memory_mb', y='runtime_ms', color='topic_name',
            opacity=0.7, labels={'memory_mb': 'Memory (MB)', 'runtime_ms': 'Runtime (ms)'}
        )
        fig_scatter.update_layout(height=350, margin=dict(t=20, b=20), legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1))
        st.plotly_chart(fig_scatter, use_container_width=True)

def render_submission_behavior_dashboard():

    # Init 
    df_general = load_general_data()
    df_topic=load_topic_data()

    # Filter
    col_title,col_problem,col_topic= st.columns([2,1,2])

    with col_title:
        st.markdown("### 📝 Submission Behaviour")
        st.caption("User submission trends and patterns over time")
    with col_problem:
        selected_question = st.selectbox("Problem", options=df_general["problem_name"].unique().tolist(), index=0)
        df_general= df_general[df_general["problem_name"]==selected_question]
    with col_topic:
        all_topics = df_topic['topic_name'].unique().tolist()            
        selected_topics = st.multiselect(
            "Topic",
            options=all_topics,
            max_selections=5,
            default=all_topics[:5],
            key="multiselect_submission_behavior"
        )
        df_topic = df_topic[df_topic["topic_name"].isin(selected_topics)]

    # Display 
    render_runtime_memory_general_line_topic_scatter(df_general,df_topic,selected_question)

    