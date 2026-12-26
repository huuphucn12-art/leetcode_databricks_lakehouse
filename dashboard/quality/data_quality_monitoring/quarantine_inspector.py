import json
import pandas as pd
import streamlit as st  
from datetime import date
from utils import _build_common_filters
from utility.connection import get_connection_for_analysis


@st.cache_data(ttl=300)
def load_dq_quarantine_details_data(
    start_date: date,
    end_date: date,
    selected_table: str,
    selected_severity: str,
    selected_category: str,
) -> pd.DataFrame:
    df = pd.DataFrame(
        {
            "run_timestamp": pd.Series(dtype="datetime64[ns]"),
            "table_name": pd.Series(dtype="string"),
            "severity": pd.Series(dtype="string"),
            "rule_category": pd.Series(dtype="string"),
            "rule_name": pd.Series(dtype="string"),
            "column_name": pd.Series(dtype="string"),
            "error_message": pd.Series(dtype="string"),
            "raw_payload": pd.Series(dtype="string"),
        }
    )
    try:
        inspector_params, table_filter, rule_extra_filters = _build_common_filters(
            start_date, end_date, selected_table, selected_severity, selected_category
        )
        conn = get_connection_for_analysis()
        with conn.cursor() as cursor:
            query = f"""
                SELECT
                    run_timestamp,
                    table_name,
                    severity,
                    rule_category,
                    rule_name,
                    column_name,
                    error_message,
                    raw_payload
                FROM quarantine_detail
                WHERE run_date BETWEEN :start_date AND :end_date {table_filter} {rule_extra_filters}
                ORDER BY run_timestamp DESC
                LIMIT 500
            """
            cursor.execute(query, parameters=inspector_params)
            df = pd.DataFrame(
                cursor.fetchall(), columns=[desc[0] for desc in cursor.description]
            )
    except Exception as e:
        st.error(
            title="Get error while execute load_dq_quarantine_details_data",
            icon="🚨",
            body=str(e),
        )
    return df


def render_dq_quarantine_inspector(df_details: pd.DataFrame):
    st.divider()
    with st.container(border=True):
        st.markdown("#### 🔍 Quarantine & Quality Inspector (Sample Failed Records)")
        st.caption("Select any row below to inspect its raw JSON payload")

        if df_details.empty:
            st.success("Không có bản ghi lỗi nào khớp với bộ lọc hiện tại.")
            return

        event = st.dataframe(
            df_details,
            width="stretch",
            hide_index=True,
            on_select="rerun",
            selection_mode="single-row",
            column_config={
                "run_timestamp": st.column_config.DatetimeColumn(
                    "Timestamp", format="YYYY-MM-DD HH:mm"
                ),
                "table_name": "Table Name",
                "severity": st.column_config.TextColumn("Severity"),
                "rule_category": "Category",
                "rule_name": "Failed Rule",
                "column_name": "Column",
                "error_message": "Error Message",
                "raw_payload": st.column_config.TextColumn(
                    "Raw Data Preview (JSON)", width="large"
                ),
            },
        )

        selected_rows = event.selection.rows
        if selected_rows:
            selected_record = df_details.iloc[selected_rows[0]]
            with st.expander(
                f"Raw JSON Payload Detail",
                expanded=True,
            ):
                try:
                    parsed_json = json.loads(selected_record["raw_payload"])
                    st.json(parsed_json)
                except Exception:
                    st.code(selected_record["raw_payload"], language="json")
