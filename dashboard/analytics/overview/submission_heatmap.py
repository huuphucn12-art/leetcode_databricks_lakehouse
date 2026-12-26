from datetime import datetime

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_submission_data(year):
    df = pd.DataFrame({'activity_year': pd.Series(dtype='int16')})

    try:
        params = {"year":year}
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query = f"""
                SELECT 
                    YEAR(sub_date) as activity_year,
                    sub_date as activity_date,
                    COUNT(sub_date) as submission_count
                FROM mart_submission_difficulty
                WHERE YEAR(sub_date) = :year
                GROUP BY activity_date
                ORDER BY activity_date 
            """
            cursor.execute(query, parameters=params)
            df_submission=pd.DataFrame(cursor.fetchall(), columns=[desc[0] for desc in cursor.description])
            
        df_submission['activity_date'] = pd.to_datetime(df_submission['activity_date'])  
        available_years = sorted(df_submission["activity_year"].unique().tolist(),reverse=True)
        date_range = pd.date_range(start=f"{available_years[-1]}-01-01", end = f"{available_years[0]}-12-31")
        df_date = pd.DataFrame({
            "activity_date": date_range,
            "activity_year": date_range.year
        })

        df = pd.merge(df_date,df_submission, on = ["activity_date","activity_year"], how = "left")

    except Exception as e:
        st.error(title="Get error while execute load_submission_data", icon="🚨", body="")
    return df


def render_submission_heatmap(df_submission):
    st.divider()
    with st.container(border=True):
        st.markdown("#### 🟩 Activity Heatmap")
        if not df_submission.empty:
            df_submission = df_submission.copy()
            df_submission['weekday'] = df_submission['activity_date'].dt.weekday
            df_submission['week'] = df_submission['activity_date'].dt.isocalendar().week
            df_submission['year'] = df_submission['activity_date'].dt.year
            df_submission['month'] = df_submission['activity_date'].dt.month

            df_submission.loc[(df_submission['month'] == 1) & (df_submission['week'] >= 52), 'week'] = 0
            df_submission.loc[(df_submission['month'] == 12) & (df_submission['week'] == 1), 'week'] = 53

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
            current_month_tick = None

            current_year = datetime.now().year
            current_month = datetime.now().month

            year_months = df_submission[['year', 'month']].drop_duplicates()

            for _, row in year_months.iterrows():
                y = row['year']
                m = row['month']
                
                first_day = df_submission[(df_submission['year'] == y) & (df_submission['month'] == m)].iloc[0]
                week_val = first_day['week']
                month_ticks.append(week_val)
                
                if y == current_year and m == current_month:
                    month_labels.append(f"<b><span style='color: white;'>{month_names[m-1]}</span></b>")
                    current_month_tick = week_val
                else:
                    month_labels.append(month_names[m-1])
                    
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
                plot_bgcolor='#0d1117', 
                paper_bgcolor='#0d1117',
                height=220,
                margin=dict(t=30, b=20, l=40, r=20),
                xaxis=dict(
                    tickmode='array',
                    tickvals=month_ticks,
                    ticktext=month_labels,
                    showgrid=False,
                    zeroline=False,
                    side='top',         
                    tickfont=dict(color='#c9d1d9', size=13)
                ),
                yaxis=dict(
                    tickmode='array',
                    tickvals=[1, 3, 5], 
                    ticktext=['Fri', 'Wed', 'Mon'], 
                    showgrid=False,
                    zeroline=False,
                    tickfont=dict(color='#c9d1d9', size=13)
                )
            )
            if current_month_tick is not None:
                fig_heatmap.add_shape(
                    type="circle",
                    xref="x", 
                    yref="paper",
                    x0=current_month_tick - 1.1,
                    x1=current_month_tick + 1.1,
                    y0=1.20,
                    y1=1.10,
                    line_color="red",
                    line_width=2
                )
            st.plotly_chart(fig_heatmap, width='stretch', config={'displayModeBar': False})
        else:
            st.warning(title="No data",body="")
