import streamlit as st
import pandas as pd
import plotly.express as px
from streamlits.scripts.utils import init_connection
import plotly.graph_objects as go
import calendar
from datetime import date

@st.cache_data
def load_score_data():
    try:
        connection=init_connection()
        cursor=connection.cursor()
        query="""
                WITH cte_basic as
                (
                    SELECT 
                        s.sub_date,
                        s.question_id,
                        q.difficulty,
                        s.status_display
                    FROM fact_submission as s
                    JOIN dim_question as q
                    ON s.question_id=q.question_id
                ), cte_difficulty_count as
                (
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
                GROUP BY YEAR(sub_date),MONTH(sub_date),difficulty)
                ,cte_failed_attempt as
                (
                SELECT 
                    YEAR(sub_date) as activity_year,
                    MONTH(sub_date) as activity_month,
                    COUNT(status_display) as failed_attempt 

                FROM cte_basic
                WHERE status_display!='Accepted'
                GROUP BY YEAR(sub_date), MONTH(sub_date)
                )
                ,cte_active_day as
                (
                SELECT 
                    YEAR(sub_date) as activity_year,
                    MONTH(sub_date) as activity_month,
                    COUNT(DISTINCT DAY(sub_date)) as active_days
                FROM cte_basic
                GROUP BY YEAR(sub_date),MONTH(sub_date)
                ),
                cte_analysis as
                (
                SELECT 
                    c1.activity_year,
                    c1.activity_month,
                    COALESCE(SUM(CASE WHEN c2.difficulty='Easy' THEN c2.solved_count END),0) as easy_count,
                    COALESCE(SUM(CASE WHEN c2.difficulty='Medium' THEN c2.solved_count END),0) as medium_count,
                    COALESCE(SUM(CASE WHEN c2.difficulty='Hard' THEN c2.solved_count END),0) as hard_count,
                    COALESCE(MAX(c3.failed_attempt),0) as failed_attempt,
                    COALESCE(MAX(c1.active_days),0) as active_day
                FROM cte_active_day as c1
                LEFT JOIN cte_difficulty_count as c2 
                    ON c1.activity_year=c2.activity_year AND c1.activity_month=c2.activity_month
                LEFT JOIN cte_failed_attempt as c3 
                    ON c1.activity_year=c3.activity_year AND c1.activity_month=c3.activity_month
                GROUP BY c1.activity_year, c1.activity_month
                )
                SELECT 
                    activity_year,
                    activity_month,
                    easy_count+3*medium_count+5*hard_count-0.5*failed_attempt + 2*active_day as performance_score,
                    CASE 
                        WHEN easy_count+3*medium_count+5*hard_count-0.5*failed_attempt + 2*active_day > AVG(easy_count+3*medium_count+5*hard_count-0.5*failed_attempt + 2*active_day)OVER() THEN 1
                        ELSE 0
                    END is_above_avg
                FROM cte_analysis
                ORDER BY activity_year,activity_month
            """

        cursor.execute(query)

        df= pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])
        df["performance_score"]=df["performance_score"].astype(float)

        cursor.close()
        connection.close()

        return df
    except Exception as e:
        print("=================================")
        print(e)
        return pd.DataFrame()

@st.cache_data
def load_daily_pace():
    try:
        connection=init_connection()
        cursor=connection.cursor()

        query="""
            SELECT 
                YEAR(sub_date) as activity_year,
                MONTH(sub_date) as activity_month,
                DAY(sub_date) as day_of_month,
                SUM(CASE WHEN status_display='Accepted' THEN 1 ELSE 0 END) as solved_count,
                COUNT(*) as submission_count
            FROM fact_submission
            GROUP BY YEAR(sub_date),MONTH(sub_date),DAY(sub_date)
            ORDER BY YEAR(sub_date),MONTH(sub_date),DAY(sub_date)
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
def load_topic_spotlight():
    try:
        connection=init_connection()
        cursor=connection.cursor()

        query="""
            SELECT 
                YEAR(s.sub_date) as activity_year,
                MONTH(s.sub_date) as activity_month,
                t.topic_tag as topic_name,
                SUM(CASE WHEN s.status_display='Accepted' THEN 1 ELSE 0 END) AS solved_count,
                ROUND(SUM(CASE WHEN s.status_display='Accepted' THEN 1 ELSE 0 END)*100.0/count(*),2) as accuracy_rate
            FROM fact_submission as s
            JOIN dim_topic as t
            ON s.question_id=t.question_id
            GROUP BY YEAR(s.sub_date),MONTH(s.sub_date), t.topic_tag
            ORDER BY SUM(CASE WHEN s.status_display='Accepted' THEN 1 ELSE 0 END) DESC,	ROUND(SUM(CASE WHEN s.status_display='Accepted' THEN 1 ELSE 0 END)*1.0/count(*),2) DESC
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
def load_daily_challenge_data():
    try:
        connection=init_connection()
        cursor=connection.cursor()

        query="""

            SELECT 
                YEAR(d.date) AS activity_year,
                MONTH(d.date) AS activity_month,
                DAY(d.date) as day_of_month,
                d.date AS activity_date,
                CASE WHEN s.question_id is null then 0 else 1 END as is_completed,
                CONCAT(q.question_frontend_id,'. ',d.question_title) as problem_name
            FROM dim_daily as d
            LEFT JOIN 
            (
            SELECT DISTINCT
                question_id,
                sub_date
            FROM fact_submission
            WHERE status_display='Accepted') AS s
            ON s.question_id=d.question_id and d.date=s.sub_date
            JOIN dim_question as q
            ON d.question_id=q.question_id
            ORDER BY d.date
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

def render_preformance_score_area(df_score):
    st.divider()
    st.markdown("#### 🏆 Performance Score")
    st.caption("A comprehensive assessment index based on assignment difficulty, submission optimization, and discipline")

    if not df_score.empty:
        avg_score = df_score['performance_score'].mean()
        
        fig_score = px.area(
            df_score, 
            x='activity_month', 
            y='performance_score',
            markers=True,
            labels={'activity_month': 'Month', 'performance_score': 'Total Score'}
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
            xaxis=dict(tickmode='linear', dtick=1, showgrid=False),
            yaxis=dict(showgrid=True, gridcolor='rgba(200,200,200,0.1)'),
            plot_bgcolor='rgba(0,0,0,0)',
            margin=dict(t=20, b=10),
            height=300
        )
        st.plotly_chart(fig_score, use_container_width=True)

def render_practice_pace_barline_daily_challenge_calender(df_pace,df_daily,selected_year,selected_month):
    st.divider()
    col_bar_line,col_calender = st.columns(2)

    with col_bar_line:
        st.markdown("#### 🏃 Daily Practice Pace")
        st.caption("Total Submissions vs Accepted Submissions")
        fig_pace = go.Figure()
        
        # Bar
        fig_pace.add_trace(go.Bar(
            x=df_pace['day_of_month'], 
            y=df_pace['solved_count'],
            name='Solved Count',
            marker_color='#00b8a3'
        ))
        # Line
        fig_pace.add_trace(go.Scatter(
            x=df_pace['day_of_month'], 
            y=df_pace['submission_count'],
            name='Submissions',
            mode='lines+markers',
            line=dict(color='#ffc01e', width=3),
            marker=dict(size=6)
        ))
        
        fig_pace.update_layout(
            xaxis=dict(title="Day of month", tickmode='linear', dtick=1),
            yaxis=dict(title="Count"),
            hovermode="x unified",
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
            margin=dict(t=30, b=10),
            height=350
        )
        st.plotly_chart(fig_pace, use_container_width=True)

    with col_calender:
        st.markdown("#### 🗓️ Daily Coding Challenge")
        st.caption("Monthly Challenge Tracking")
        today = date.today()

        # Khởi tạo CSS dùng chung cho các ô
        st.markdown("""
            <style>
            .day-cell { height: 60px; display: flex; flex-direction: column; justify-content: center; align-items: center; cursor: pointer; color: #eff2f6; }
            .day-num { font-size: 16px; margin-bottom: 4px; }
            .dot-missed { width: 4px; height: 4px; background-color: #ef4743; border-radius: 50%; }
            .icon-completed { width: 28px; height: 28px; border: 2.5px solid #007aff; border-radius: 50%; display: flex; justify-content: center; align-items: center; color: #007aff; font-weight: bold; font-size: 14px; }
            .icon-today { width: 34px; height: 34px; background-color: #2cbb5d; border-radius: 50%; display: flex; justify-content: center; align-items: center; color: white; font-weight: bold; font-size: 16px; }
            </style>
        """, unsafe_allow_html=True)

        calendar.setfirstweekday(calendar.SUNDAY)
        cal = calendar.monthcalendar(selected_year, selected_month)
        weekdays = ["S", "M", "T", "W", "T", "F", "S"]
        
        # Dựng Header các thứ trong tuần bằng st.columns
        header_cols = st.columns(7)
        for i, day_name in enumerate(weekdays):
            header_cols[i].markdown(f"<div style='text-align: center; font-weight: bold; color: #8a8a8a;'>{day_name}</div>", unsafe_allow_html=True)

        st.markdown("<br>", unsafe_allow_html=True)

        # Dựng ma trận lịch bằng vòng lặp st.columns
        for week in cal:
            week_cols = st.columns(7)
            for i, day in enumerate(week):
                if selected_year== today.year and selected_month==today.month and day>today.day:
                    cell_html = f"<div class='day-cell' {""}><div class='day-num'>{day}</div></div>"
                    week_cols[i].markdown(cell_html, unsafe_allow_html=True)
                    continue
                if day == 0:
                    week_cols[i].write("") # Ô trống
                else:
                    row_data = df_daily[df_daily['day_of_month'] == day].iloc[0]
                    cell_date = row_data['activity_date']
                    is_completed = row_data['is_completed']
                    problem_name = row_data['problem_name']
                    
                    # Tooltip HTML
                    tooltip = f"title='{problem_name}'"
                    
                    # Render HTML theo 4 điều kiện logic UI
                    if cell_date == today:
                        # Hôm nay: Nền xanh lá
                        cell_html = f"<div class='day-cell' {tooltip}><div class='icon-today'>{day}</div></div>"
                    elif is_completed == 1:
                        # Hoàn thành: Tick xanh dương
                        cell_html = f"<div class='day-cell' {tooltip}><div class='icon-completed'>✓</div></div>"
                    else:
                        # Bỏ lỡ: Số + Chấm đỏ
                        cell_html = f"""
                        <div class='day-cell' {tooltip}>
                            <div class='day-num'>{day}</div>
                            <div class='dot-missed'></div>
                        </div>
                        """
                    week_cols[i].markdown(cell_html, unsafe_allow_html=True)

def render_topic_bubble(df_topic):
    st.divider()
    st.markdown("#### 🫧 Core Topic Landscape")
    st.caption("Acceptance Rate of Top-Submitted Topics")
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
        yaxis=dict(title="Accepted Rate %", range=[0, 105]),
        xaxis=dict(title=""),
        showlegend=False,
        margin=dict(t=10, b=20),
        height=350
    )
    st.plotly_chart(fig_bubble, use_container_width=True)

def render_monthly_performance_dashboard():
    col_title,col_yr,col_mo = st.columns([3,1,1])

    with col_title:
        st.markdown("### 📈 Monthly Performance")
        st.caption("Track progress, performance, and shifting learning focus month over month")

    # Load data
    df_score = load_score_data()
    df_pace = load_daily_pace()
    df_topic = load_topic_spotlight()
    df_daily= load_daily_challenge_data()

    # Filter
    with col_yr:
        selected_year = st.selectbox("Year:", options=sorted(df_daily["activity_year"].unique().tolist(),reverse=True), index=0, key="selectbox_year_monthly_detail")

        df_pace_yr=df_pace[df_pace["activity_year"]== selected_year]
        df_topic_yr=df_topic[df_topic["activity_year"]== selected_year]
        df_daily_yr=df_daily[df_daily["activity_year"]==selected_year]
        df_score_yr = df_score[df_score['activity_year'] == selected_year]

    with col_mo:
        selected_month = st.selectbox("Month:", options=sorted(df_daily["activity_month"].unique().tolist(), reverse=True), index=0, key= "selectbox_month_monthly_detail") 

        df_pace_yr_mo=df_pace_yr[df_pace_yr["activity_month"]==selected_month]
        df_topic_yr_mo=df_topic_yr[df_topic_yr["activity_month"]==selected_month].head(6)
        df_daily_yr_mo = df_daily_yr[df_daily_yr["activity_month"]==selected_month]
    # Display
    render_preformance_score_area(df_score_yr)    
    render_practice_pace_barline_daily_challenge_calender(df_pace_yr_mo,df_daily_yr_mo,selected_year,selected_month)
    render_topic_bubble(df_topic_yr_mo)


