import pandas as pd
import streamlit as st  
from datetime import date
import plotly.express as px
from utils import _build_common_filters
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_dq_rule_metrics_data(
    start_date: date,
    end_date: date,
    selected_table: str,
    selected_severity: str,
    selected_category: str,
) -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "table_name": pd.Series(dtype="string"),
            "rule_category": pd.Series(dtype="string"),
            "rule_name": pd.Series(dtype="string"),
            "violations": pd.Series(dtype="int64"),
        }
    )
    try:
        rule_params, table_filter, rule_extra_filters = _build_common_filters(
            start_date, end_date, selected_table, selected_severity, selected_category
        )
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query = f"""
                SELECT
                    table_name,
                    rule_category,
                    rule_name,
                    COUNT(*) AS violations
                FROM quarantine_detail
                WHERE run_date BETWEEN :start_date AND :end_date {table_filter} {rule_extra_filters}
                GROUP BY table_name, rule_category, rule_name
            """
            cursor.execute(query, parameters=rule_params)
            df = pd.DataFrame(
                cursor.fetchall(), columns=[desc[0] for desc in cursor.description]
            )
    except Exception as e:
        st.error(
            title="Get error while execute load_dq_rule_metrics_data",
            icon="🚨",
            body=str(e),
        )
    return df


def render_dq_rule_pareto_and_heatmap(df_rules: pd.DataFrame):
    st.divider()
    col_pareto, col_heatmap = st.columns(2)

    with col_pareto:
        with st.container(border=True):
            st.markdown("#### 🚨 Top Rule Violations (Pareto)")
            st.caption("Most frequently triggered validation rules")
            if not df_rules.empty:
                df_top_rules = (
                    df_rules.groupby("rule_name", as_index=False)["violations"]
                    .sum()
                    .sort_values("violations", ascending=True)
                    .tail(10)
                )
                fig_pareto = px.bar(
                    df_top_rules,
                    x="violations",
                    y="rule_name",
                    orientation="h",
                    text_auto=True,
                    color_discrete_sequence=["#3498db"],
                    labels={"violations": "Violation Count", "rule_name": ""},
                )
                fig_pareto.update_layout(height=350, margin=dict(t=20, b=20))
                st.plotly_chart(fig_pareto, width="stretch")
            else:
                st.warning("No data")

    with col_heatmap:
        with st.container(border=True):
            st.markdown("#### 🔥 DQ Failure Heatmap")
            st.caption("Violation concentration across tables and rule dimensions")
            if not df_rules.empty:
                pivot_hm = df_rules.pivot_table(
                    index="table_name",
                    columns="rule_category",
                    values="violations",
                    aggfunc="sum",
                    fill_value=0,
                )
                fig_hm = px.imshow(
                    pivot_hm,
                    text_auto=True,
                    aspect="auto",
                    color_continuous_scale="YlOrRd",
                    labels=dict(
                        x="Rule Category", y="Table", color="Violations"
                    ),
                )
                fig_hm.update_layout(height=350, margin=dict(t=20, b=20))
                st.plotly_chart(fig_hm, width="stretch")
            else:
                st.warning("No data")
