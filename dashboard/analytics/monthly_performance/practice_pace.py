import calendar
from datetime import date

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_daily_pace(year, month):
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
                    year(sub_date) as activity_year,
                    month(sub_date) as activity_month,
                    day(sub_date) as day_of_month,
                    COUNT(DISTINCT CASE WHEN status_display = "Accepted" THEN question_id END) as solved_count,
                    COUNT(question_id) as submission_count
                FROM mart_submission_difficulty
                WHERE year(sub_date) = :year AND month(sub_date) = :month
                GROUP BY activity_year,activity_month,day_of_month
                ORDER BY activity_year,activity_month,day_of_month            
            """
            cursor.execute(query, parameters=params)
            df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])

    except Exception as e:
        st.error(title="Get error while execute load_daily_pace", icon="🚨", body="")
    return df


@st.cache_data(ttl=300)
def load_daily_challenge_data(year, month):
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
                    year(daily_date) as activity_year,
                    month(daily_date) as activity_month,
                    day(daily_date) as day_of_month,
                    daily_date as activity_date,
                    COUNT(DISTINCT CASE WHEN daily_date = sub_date and status_display = "Accepted" THEN 1 END) as is_completed,
                    concat(question_frontend_id,". ",question_title) as problem_name
                FROM mart_submission_daily
                WHERE year(sub_date) = :year AND month(sub_date) = :month
                GROUP BY activity_year,activity_month,day_of_month,activity_date,question_frontend_id,question_title
                ORDER BY activity_year,activity_month,day_of_month,activity_date
            """
            cursor.execute(query, parameters=params)
            df = pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])
    except Exception as e:
        st.error(title="Get error while execute load_daily_challenge_data", icon="🚨", body="")
    return df


def render_practice_pace_barline_daily_challenge_calender(df_pace,df_daily,selected_year,selected_month):
    st.divider()
    col_bar_line,col_calender = st.columns(2)
    with col_bar_line:
        with st.container(border=True):
            st.markdown("#### 🏃 Daily Practice Pace")
            st.caption("Total Submissions vs Accepted Submissions")

            if not df_pace.empty:
                df_pace = df_pace.copy()
                df_pace['day_of_month'] = df_pace['day_of_month'].astype(str)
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
                    xaxis=dict(title="Day of month", type = 'category'),
                    yaxis=dict(title="Count"),
                    hovermode="x unified",
                    legend=dict(orientation="h", yanchor="bottom", y=1, xanchor="right", x=1),
                    margin=dict(t=30, b=10),
                    height=400
                )
                st.plotly_chart(fig_pace, width='stretch')
            else: 
                st.warning("No data")

    with col_calender:
        with st.container(border=True,height=522):
            st.markdown("#### 🗓️ Daily Coding Challenge")
            st.caption("Monthly Challenge Tracking")

            if not df_daily.empty:
                today = date.today()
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
                
                header_cols = st.columns(7)
                for i, day_name in enumerate(weekdays):
                    header_cols[i].markdown(f"<div style='text-align: center; font-weight: bold; color: #8a8a8a;'>{day_name}</div>", unsafe_allow_html=True)

                st.markdown("<br>", unsafe_allow_html=True)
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
                            df_filter = df_daily[df_daily['day_of_month'] == day]
                            if df_filter.empty:
                                cell_date = date(selected_year,selected_month,day)
                                is_completed = None
                                problem_name = "No data available, please upload new data"

                            else:
                                row_data = df_filter.iloc[0]
                                cell_date = row_data['activity_date']
                                is_completed = row_data['is_completed']
                                problem_name = row_data['problem_name']
                                
                            tooltip = f"title='{problem_name}'"
                            
                            if cell_date == today:
                                # Hôm nay: Nền xanh lá
                                cell_html = f"<div class='day-cell' {tooltip}><div class='icon-today'>{day}</div></div>"
                            elif is_completed == 1:
                                # Hoàn thành: Tick xanh dương
                                cell_html = f"""
                                            <div class='day-cell' {tooltip}>
                                                <div class='icon-completed'>✓</div>
                                            </div>
                                """
                            else:
                                # Bỏ lỡ: Số + Chấm đỏ
                                cell_html = f"""
                                <div class='day-cell' {tooltip}>
                                    <div class='day-num'>{day}</div>
                                    <div class='dot-missed'></div>
                                </div>
                                """
                            week_cols[i].markdown(cell_html, unsafe_allow_html=True)
                st.html("<div style='height: 15px;'></div>")
            else:
                st.warning("No data")
