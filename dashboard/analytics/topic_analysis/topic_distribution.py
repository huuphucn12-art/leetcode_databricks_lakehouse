import pandas as pd
import plotly.express as px
import streamlit as st


def render_topic_distribution_treemap_error_rate_stacked(df):
    st.divider()
    col_tree, col_error = st.columns(2)

    with col_tree:
        with st.container(border=True):
            st.markdown("#### 🧱 Topic Distribution (Treemap)")
            st.caption("Size: Practice Volume | Color: Average Difficulty")
            if not df.empty:
                fig_tree = px.treemap(
                    df,
                    path=[px.Constant("Topic Name"), "topic_name"],
                    values="total_solved",
                    color="avg_difficulty_score",
                    color_continuous_scale="Blues",
                    labels={"avg_difficulty_score": "Average Difficulty Score"},
                )
                fig_tree.update_layout(margin=dict(t=20, b=20, l=10, r=10), height=350)
                st.plotly_chart(fig_tree, width="stretch")
            else:
                st.warning("No data")
    with col_error:
        with st.container(border=True):
            st.markdown("#### 🚨 Error Anatomy")
            st.caption("Error type distribution prior to acceptance.")
            if not df.empty:

                df_errors = df.melt(
                    id_vars=["topic_name"],
                    value_vars=["wa_rate", "tle_rate", "mle_rate", "re_rate"],
                    var_name="error_type",
                    value_name="rate",
                )

                error_map = {
                    "wa_rate": "Wrong Answer",
                    "tle_rate": "Time Limit",
                    "mle_rate": "Memory Limit",
                    "re_rate": "Runtime Error",
                }
                df_errors["error_type"] = df_errors["error_type"].map(error_map)

                fig_error = px.bar(
                    df_errors,
                    x="topic_name",
                    y="rate",
                    color="error_type",
                    barmode="stack",
                    color_discrete_map={
                        "Wrong Answer": "#ff375f",
                        "Time Limit": "#ffc01e",
                        "Memory Limit": "#8e44ad",
                        "Runtime Error": "#e67e22",
                    },
                    labels={
                        "topic_name": "Topic",
                        "rate": "Rate %",
                        "error_type": "Error Types",
                    },
                )
                fig_error.update_layout(
                    barmode="stack",
                    margin=dict(t=20, b=20),
                    height=350,
                    legend=dict(
                        orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1
                    ),
                )
                st.plotly_chart(fig_error, width="stretch")
            else:
                st.warning("No data")
