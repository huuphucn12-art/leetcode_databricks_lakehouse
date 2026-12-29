# Data quality monitoring dashboard

The data-quality application is located at `dashboard/quality/app.py`. It monitors records rejected or flagged by DQX checks in the Lakehouse pipeline: Bronze ingestion -> DQX validation -> Silver for valid records and quarantine for invalid records.

The dashboard reads the Gold `quarantine_summary` and `quarantine_detail` views and is organized into one monitoring view with the following sections:

- **Filters** - scopes KPI cards and visualizations to a date range, source table, severity, and rule category.
- **KPI overview** - summarizes overall quality and ingested, valid, error, and warning record counts.
- **Quality by table** - compares valid, warning, and error proportions across source tables.
- **Volume and DQ score trend** - compares daily ingestion volume with the daily quality score.
- **Rule violations** - highlights the most frequently triggered validation rules.
- **Failure heatmap** - shows violation concentration across source tables and rule categories.
- **Quarantine inspector** - lists matching quarantined records and exposes the raw JSON payload for inspection.

Dashboard queries use Streamlit's five-minute data cache.

## Filters

The dashboard provides four filters in the top row:

- **Date range:** defaults to the previous 30 days through today and cannot include a future end date.
- **Table name:** supports `All`, `submission`, `contest`, `question_information`, `question_topic`, and `question_daily`.
- **Severity:** supports `All`, `ERROR`, and `WARN`.
- **Rule category:** supports `All`, `Completeness`, `Uniqueness`, and `Range/Validity`.

Table, severity, and rule-category filters can be left at `All` to include all matching records.

## KPI overview
![KPI overview](kpi_metric.png)

Five KPI cards summarize the selected period:

- **Overall DQ score:** percentage of ingested records marked as valid.
- **Total ingested:** total records processed in the selected period.
- **Valid records:** records that passed DQX checks.
- **Quarantined - errors:** records rejected or flagged at error severity.
- **Quarantined - warnings:** records quarantined or flagged at warning severity.

Each card compares the current period with the immediately preceding period of the same length. Error and warning cards use inverse delta colors, so a reduction is presented positively.

## Quality by table
<img src="quality_by_table.png" alt="Quality by Table" width="500">

The stacked bar chart compares each source table using 100% proportions:

- **Valid** - percentage of ingested records that passed validation.
- **Warning** - percentage of ingested records associated with warning violations.
- **Error** - percentage of ingested records associated with error violations.

Use this section to identify which source tables contribute the largest share of warnings or errors during the selected period.

## Volume and DQ score trend
<img src="dq_score_trend.png" alt="DQ score trend" width="500">

The combination chart plots:

- **Total records:** daily ingestion volume shown as bars.
- **DQ score:** the daily percentage of valid records shown as a green line.
- **Average score:** a dashed horizontal reference line showing the mean DQ score across the selected period.

Together, these measures make it possible to distinguish volume spikes from actual quality degradation.

## Rule violations
<img src="rule_violation.png" alt="Rule Violations" width="500">

The Pareto-style horizontal bar chart lists the ten rule names with the highest violation counts in the selected period.

- Rule names are sorted from the least to the most frequent violation count.
- Severity and rule-category filters determine which quarantine details are included.
- The table filter limits violations to the selected source table.

This view helps prioritize validation rules that require pipeline or source-data remediation.

## Failure heatmap
<img src="failure_heatmap.png" alt="Failure Heatmap" width="500">

The heatmap shows violation counts grouped by source table and rule category.

- Rows represent source tables.
- Columns represent rule categories.
- Cell color and text represent the number of violations.
- Darker or redder cells indicate a higher violation concentration.

Use the heatmap to locate the table/category combinations that generate the most quarantine failures.

## Quarantine inspector
![Quarantine inspector](quarantine_inspector.png)

The quarantine inspector provides a selectable table of matching failed records with:

- Run timestamp
- Source table
- Severity
- Rule category
- Failed rule name
- Column name
- Error message
- Raw data preview

The detail query is limited to 500 most recent matching records. Select one row to open an expanded raw JSON payload. If the payload is valid JSON, it is displayed as formatted JSON; otherwise, the dashboard displays the original text in a code block.
