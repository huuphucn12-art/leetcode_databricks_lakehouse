import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import date
from streamlits.scripts.utils import init_connection

@st.cache_data
def load_topic_data():
    try:
        connection=init_connection()
        cursor=connection.cursor()

        query="""
            WITH cte_basic as
            (
            SELECT 
                s.sub_date,s.question_id
            FROM fact_submission as s
            WHERE s.status_display='Accepted'
            GROUP BY s.sub_date,s.question_id
            )
            SELECT 
                YEAR(cb.sub_date) as activity_year,
                MONTH(cb.sub_date) as activity_month,
                t.topic_tag as topic_name,
                COUNT(t.topic_tag) as solved_count
            FROM cte_basic as cb
            JOIN dim_topic as t
            ON cb.question_id= t.question_id
            GROUP BY YEAR(cb.sub_date),MONTH(cb.sub_date), t.topic_tag
            HAVING t.topic_tag is not null
            ORDER BY MONTH(cb.sub_date) ASC, solved_count DESC
            """

        cursor.execute(query)
        df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

        cursor.close()
        connection.close()

        return df
    except Exception as e:
        st.warning(f"ERROR WHILE UPLOAD DATA\n{e}")
        return pd.DataFrame()

@st.cache_data
def load_error_data():
    try:
        connection= init_connection()
        cursor= connection.cursor()

        query=f"""
            SELECT 
                YEAR(s.sub_date) as activity_year,
                q.difficulty,
                SUM(CASE WHEN s.status_display='Accepted' THEN 1 ELSE 0 END) as total_accepted,
                SUM(CASE WHEN s.status_display='Wrong Answer' THEN 1 ELSE 0 END) as wa_count,
                SUM(CASE WHEN s.status_display='Time Limit Exceeded' THEN 1 ELSE 0 END) as tle_count,
                SUM(CASE WHEN s.status_display='Runtime Error' THEN 1 ELSE 0 END) as re_count,
                COUNT(*) AS total_submissions
            FROM fact_submission as s
            JOIN dim_question as q
            ON s.question_id=q.question_id
            GROUP BY YEAR(s.sub_date), q.difficulty
            """

        cursor.execute(query)
        df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

        cursor.close()
        connection.close()
        return df
    except Exception as e:
        st.warning(f"ERROR WHILE UPLOAD DATA\n{e}")
        return pd.DataFrame()

@st.cache_data
def load_overall_data():
    try:
        connection=init_connection()
        cursor = connection.cursor()
        query = """
                WITH cte_basic as
                (
                SELECT 
                    s.sub_id,
                    q.question_id,
                    s.sub_date,
                    q.difficulty,
                    s.status_display,
                    s.language
                FROM fact_submission as s
                LEFT JOIN dim_question as q 
                ON s.question_id=q.question_id)
                ,cte_kpi_submission as
                (
                SELECT 
                    (SELECT COUNT(DISTINCT question_id) FROM cte_basic WHERE status_display='Accepted') as total_solved,
                    (SELECT COUNT(DISTINCT question_id) FROM cte_basic WHERE status_display='Accepted' and difficulty='Easy') as easy_solved,
                    (SELECT COUNT(DISTINCT question_id) FROM cte_basic WHERE status_display='Accepted' and difficulty='Medium') as medium_solved,
                    (SELECT COUNT(DISTINCT question_id) FROM cte_basic WHERE status_display='Accepted' and difficulty='Hard') as hard_solved,
                    COUNT(sub_id) as total_submissions,
                    SUM(CASE WHEN status_display='Accepted' THEN 1 ELSE 0 END) as accepted_submissions,
                    (SELECT COUNT(question_id) FROM dim_question WHERE difficulty='Easy') as total_easy_question ,
                    (SELECT COUNT(question_id) FROM dim_question WHERE difficulty='Medium') as total_medium_question, 
                    (SELECT COUNT(question_id) FROM dim_question WHERE difficulty='Hard') as total_hard_question
                FROM cte_basic
                )
                ,cte_basic_streak as
                (
                SELECT 
                    YEAR(sub_date) as year,
                    MONTH(sub_date) as month,
                    DAY(sub_date) as day,
                    DAY(sub_date) - ROW_NUMBER() OVER(PARTITION BY YEAR(sub_date),MONTH(sub_date) ORDER BY YEAR(sub_date), MONTH(sub_date), DAY(sub_date)) as rr1
                FROM (
                SELECT 
                    DISTINCT sub_date
                FROM cte_basic
                WHERE status_display='Accepted') as t
                )

                ,cte_longest_streak as 
                (
                SELECT 
                    MAX(total) as longest_streak
                FROM (
                SELECT 
                    year,month,rr1,
                    COUNT(*) as total
                FROM cte_basic_streak
                GROUP BY year,month,rr1) as t2)
                ,cte_current_streak as
                (
                SELECT 
                    COALESCE(MAX(t3.total),0) as current_streak
                FROM cte_basic_streak as t4
                LEFT JOIN 
                (
                SELECT 
                    year,month,rr1,
                    COUNT(*) as total
                FROM cte_basic_streak
                GROUP BY year,month,rr1
                ) as t3
                ON t3.year=t4.year and t3.month=t4.month and t3.rr1=t4.rr1
                WHERE t4.year=YEAR(GETDATE()) and t4.month=MONTH(GETDATE()) AND t4.day=DAY(GETDATE())-1
                ), cte_contest_participated as
                (
                SELECT 
                    COUNT(DISTINCT contest_id) as contests_participated
                FROM cte_basic as cb
                JOIN dim_contest as c
                ON cb.question_id=c.question_id)
                , cte_language as
                (
                SELECT 
                    language as top_language
                FROM cte_basic
                GROUP BY language
                ORDER BY COUNT(*) DESC
                LIMIT 1
                )

                SELECT *
                FROM cte_kpi_submission
                CROSS JOIN cte_current_streak
                CROSS JOIN cte_longest_streak 
                CROSS JOIN cte_contest_participated
                CROSS JOIN cte_language
        """
        cursor.execute(query)
        df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

        connection.close()
        cursor.close()
        return df
    
    except Exception as e:
        st.warning(f"ERROR WHILE UPLOAD DATA\n{e}")
        return pd.DataFrame()

@st.cache_data
def load_submission_data():
    try:
        connection=init_connection()
        cursor = connection.cursor()
        query = f"""
            SELECT 
                YEAR(sub_date) as activity_year,
                sub_date as activity_date,
                COUNT(sub_id) as submission_count
            FROM fact_submission
            GROUP BY sub_date
            ORDER BY sub_date
        """
        cursor.execute(query)
        df_submission=pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

        cursor.close()
        connection.close()

        df_submission['activity_date'] = pd.to_datetime(df_submission['activity_date'])  

        past_yr=df_submission.head(1)["activity_date"].dt.year.iloc[0]
        past_mo=df_submission.head(1)["activity_date"].dt.month.iloc[0]

        now_yr= date.today().year
        now_mo=date.today().month

        if now_mo==12:
            dates = pd.date_range(start=f"{past_yr}-{past_mo}", end=f"{now_yr}-{now_mo}-31")
        else:
            dates = pd.date_range(start=f"{past_yr}-{past_mo}", end=f"{now_yr}-{now_mo+1}")

        df_basic = pd.DataFrame({'activity_date': dates})
        df_final=pd.merge(df_basic,df_submission,on="activity_date",how="left").fillna(0)
        
        df_final["activity_year"]= pd.to_datetime(df_final['activity_date']).dt.year

        return df_final
    except Exception as e:
        st.warning(f"ERROR WHILE UPLOAD DATA\n{e}")
        return pd.DataFrame()

@st.cache_data
def load_difficulty_data():
    try:
        connection=init_connection()
        cursor=connection.cursor()

        query="""
            SELECT 
                YEAR(sub_date) as activity_year,
                MONTH(sub_date) as activity_month,
                difficulty,
                COUNT(*) AS solved_count
            FROM 
            (
            SELECT 
                s.sub_date,
                s.question_id,
                q.difficulty
            FROM fact_submission as s
            JOIN dim_question as q
            ON s.question_id=q.question_id
            WHERE s.status_display='Accepted'
            GROUP BY s.sub_date,
                s.question_id,
                q.difficulty) AS t
            GROUP BY YEAR(sub_date),MONTH(sub_date),difficulty
            ORDER BY YEAR(sub_date) DESC
            """

        cursor.execute(query)
        df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

        cursor.close()
        connection.close()

        return df
    except Exception as e:
        st.warning(f"ERROR WHILE UPLOAD DATA\n{e}")
        return pd.DataFrame()

@st.cache_data
def load_attempt_data():
    try:
        connection=init_connection()
        cursor=connection.cursor()

        query="""
            SELECT 
                YEAR(sub_date) as activity_year,
                MONTH(sub_date) as activity_month,
                ROUND(SUM(CASE WHEN status_display!= 'Accepted' THEN 1 ELSE 0 END)*1.0 /SUM(CASE WHEN status_display= 'Accepted' THEN 1 ELSE 0 END),2) as avg_failed_attempts
            FROM fact_submission
            GROUP BY YEAR(sub_date), MONTH(sub_date)
            ORDER BY YEAR(sub_date), MONTH(sub_date)
            """

        cursor.execute(query)
        df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

        cursor.close()
        connection.close()

        return df
    except Exception as e:
        st.warning(f"ERROR WHILE UPLOAD DATA\n{e}")
        return pd.DataFrame()

def render_difficulty_distribution_stack_average_attempt_line(df_diff,df_eff):
    col_chart1, col_chart2 = st.columns(2, gap="large")

    with col_chart1:
        st.markdown("#### 📊 Difficulty Distribution")
        st.caption("Problem volume by difficulty: Easy/Medium/Hard")
        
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
        st.plotly_chart(fig_diff, use_container_width=True)

    with col_chart2:
        st.markdown("#### 📉 Average Failed Attempts")
        st.caption("Average Failed Attempts Before Acceptance")
        
        fig_eff = px.line(
            df_eff, 
            x='activity_month', 
            y='avg_failed_attempts',
            markers=True,
            labels={'activity_month': 'Month', 'avg_failed_attempts': 'Average Failed Attempts'}
        )
        fig_eff.update_traces(line_color='#1a8cff', line_width=3, marker_size=8)
        fig_eff.update_layout(xaxis=dict(tickmode='linear', dtick=1), margin=dict(t=20))
        st.plotly_chart(fig_eff, use_container_width=True)

def render_submission_heatmap(df_submission):
    
    df_submission['weekday'] = df_submission['activity_date'].dt.weekday
    df_submission['week'] = df_submission['activity_date'].dt.isocalendar().week
    
    df_submission.loc[(df_submission['activity_date'].dt.month == 1) & (df_submission['week'] >= 52), 'week'] = 0
    df_submission.loc[(df_submission['activity_date'].dt.month == 12) & (df_submission['week'] == 1), 'week'] = 53

    pivot = df_submission.pivot(index='weekday', columns='week', values='submission_count').fillna(0)

    for i in range(7):
        if i not in pivot.index:
            pivot.loc[i] = 0
    pivot = pivot.sort_index(ascending=False)

    github_colors = [
        [0.0, '#161b22'],     # 0 bài
        [0.01, '#0e4429'],    # 1 - 3 bài
        [0.25, '#006d32'],    # 4 - 6 bài
        [0.5, '#26a641'],     # 7 - 9 bài
        [1.0, '#39d353']      # >= 10 bài
    ]
    month_names = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
    month_ticks = []
    month_labels = []

    month_range=df_submission['activity_date'].dt.month.unique().tolist()
    for month in month_range:
        first_day = df_submission[df_submission['activity_date'].dt.month == month].iloc[0]
        month_ticks.append(first_day['week'])
        month_labels.append(month_names[month-1])
        
    # 2.4 Khởi tạo biểu đồ Heatmap
    fig_heatmap = go.Figure(data=go.Heatmap(
        z=pivot.values,
        x=pivot.columns,
        y=pivot.index,
        colorscale=github_colors,
        showscale=False,      
        xgap=3, ygap=3,      
        hoverinfo="text",
        text=[[f"Week: {w}<br>Submissions: {int(val)}" for w, val in zip(pivot.columns, row)] for row in pivot.values]
    ))

    fig_heatmap.update_layout(
        plot_bgcolor='#0d1117',  # Màu nền chuẩn GitHub
        paper_bgcolor='#0d1117',
        height=220,
        margin=dict(t=30, b=20, l=40, r=20),
        xaxis=dict(
            tickmode='array',
            tickvals=month_ticks,
            ticktext=month_labels,
            showgrid=False,
            zeroline=False,
            side='top',           # Đưa tên tháng lên trên
            tickfont=dict(color='#c9d1d9', size=13)
        ),
        yaxis=dict(
            tickmode='array',
            tickvals=[1, 3, 5],   # Chỉ hiện nhãn cho T4, T6, CN (tương ứng index trong mảng lật ngược)
            ticktext=['Fri', 'Wed', 'Mon'], 
            showgrid=False,
            zeroline=False,
            tickfont=dict(color='#c9d1d9', size=13)
        )
    )
    st.divider()
    st.markdown("#### 🟩 Activity Heatmap")
        
    if not df_submission.empty:
        st.plotly_chart(fig_heatmap, use_container_width=True, config={'displayModeBar': False})
    else:
        st.info(f"Chưa có hoạt động nào được ghi nhận trong năm.")

def render_overall_metric(df_overall):
    st.divider()
    ac_rate = (df_overall['accepted_submissions'] / df_overall['total_submissions']) * 100

    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("✅ Total Solved", df_overall['total_solved'])
    col2.metric("🎯 Accepted Rate", f"{ac_rate.iloc[0]:.1f}%")
    col3.metric("🔥 Current Streak", df_overall['current_streak'])
    col4.metric("👑 Longest Streak", df_overall['longest_streak'])
    col5.metric("🏆 Contests", df_overall['contests_participated'])

def render_error_sunburst_topic_bubble(df_error,df_topic,selected_topics):
    st.divider()
    col_sun,col_bubble=st.columns([2,3])

    with col_sun:    
        st.markdown("#### 🎯 Error Distribution")
        st.caption("Proportion of errors by difficulty level")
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
        st.plotly_chart(fig_sunburst, use_container_width=True)
    with col_bubble:
        st.markdown("#### 🫧 Topic Focus")
        st.caption("Bubble size represents practice intensity")

        if selected_topics:
            df_topic_plot = df_topic[df_topic['topic_name'].isin(selected_topics)]
            df_topic_plot = df_topic_plot[df_topic_plot['solved_count'] > 0]
            if not df_topic_plot.empty:
                fig_bubble = px.scatter(
                    df_topic_plot,
                    x='activity_month',
                    y='topic_name',
                    size='solved_count',       
                    color='topic_name',        
                    size_max=35,               
                    labels={
                        'activity_month': 'Month', 
                        'topic_name': 'Topic', 
                        'solved_count': 'Count'
                    },
                    hover_data={'topic_name': False}
                )
                mo_st=df_topic_plot["activity_month"].tolist()[0]-0.5
                mo_ed=df_topic_plot["activity_month"].tolist()[-1]+0.5

                # 3. Tinh chỉnh giao diện trục và không gian
                fig_bubble.update_layout(
                    xaxis=dict(
                        tickmode='linear', 
                        dtick=1, 
                        range=[mo_st, mo_ed], 
                        showgrid=True,
                        gridcolor='rgba(200,200,200,0.1)'
                    ),
                    yaxis=dict(
                        showgrid=True,
                        gridcolor='rgba(200,200,200,0.1)',
                        title=""
                    ),
                    showlegend=False, 
                    margin=dict(t=20, b=10, l=10, r=20),
                    plot_bgcolor='rgba(0,0,0,0)',
                    height=350
                )
                st.plotly_chart(fig_bubble, use_container_width=True)
            else:
                st.info("Chưa có bài tập nào được giải cho các chủ đề này trong năm đã chọn.")
        else:
            st.warning("Vui lòng chọn ít nhất 1 chủ đề để hiển thị biểu đồ.")


def render_overview():
    # Init
    df_overall = load_overall_data()
    df_submision = load_submission_data()
    df_error = load_error_data()
    df_topic = load_topic_data()
    df_diff = load_difficulty_data()
    df_attempt = load_attempt_data()

    # Filter
    col_title,col_filter= st.columns([2,3])
    with col_title:
        st.markdown("### Overview")
        st.caption("LeetCode Profile at a Glance")
    with col_filter:
        col_yr,col_topic= st.columns([1,4])

        with col_yr:
            available_years = df_diff["activity_year"].unique().tolist()
            selected_year = st.selectbox("Year", options=available_years, index=0, key="selectbox_year_overview")

            df_submision_yr = df_submision[df_submision["activity_year"]== selected_year]
            df_diff_yr = df_diff[df_diff['activity_year'] == selected_year]
            df_attempt_yr = df_attempt[df_attempt['activity_year'] == selected_year]
            df_error_yr = df_error[df_error['activity_year'] == selected_year]
            df_topic_yr = df_topic[df_topic["activity_year"]==selected_year]

        with col_topic:
            all_topics = df_topic['topic_name'].unique().tolist()            
            selected_topics = st.multiselect(
                "Topic",
                options=all_topics,
                default=all_topics[:5],
                max_selections=5,
                key="multiselect_topic_overview"
            )

    # Display
    render_overall_metric(df_overall)
    render_submission_heatmap(df_submision_yr)
    render_error_sunburst_topic_bubble(df_error_yr,df_topic_yr,selected_topics)
    render_difficulty_distribution_stack_average_attempt_line(df_diff_yr,df_attempt_yr)
