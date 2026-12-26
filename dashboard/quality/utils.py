from datetime import date


def _build_common_filters(
    start_date: date,
    end_date: date,
    selected_table: str,
    selected_severity: str = "All",
    selected_category: str = "All",
):
    params = {"start_date": str(start_date), "end_date": str(end_date)}
    table_filter = ""
    if selected_table != "All":
        table_filter = "AND table_name = :table_name"
        params["table_name"] = selected_table

    rule_extra_filters = ""
    if selected_severity != "All":
        rule_extra_filters += " AND severity = :severity"
        params["severity"] = selected_severity
    if selected_category != "All":
        rule_extra_filters += " AND rule_category = :rule_category"
        params["rule_category"] = selected_category

    return params, table_filter, rule_extra_filters