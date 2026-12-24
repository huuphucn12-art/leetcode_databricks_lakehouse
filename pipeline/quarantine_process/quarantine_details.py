from datetime import date
from functools import reduce
from pyspark.sql import DataFrame, functions as F
from databricks.sdk.runtime import spark
from utility.times import is_valid_weekend

def create_issue_df(issue: str, table_name: str, path) -> DataFrame:
    severity = "WARN" if issue == "_warnings" else "ERROR"

    df = spark.read.load(path)\
        .where(F.col("quarantine_date") == date.today())
    
    payload_cols = [
        c for c in df.columns if c not in ("_errors", "_warnings", "quarantine_date")
    ]

    df_profiling = (
        df.where(F.size(F.col(issue)) > 0)
        .withColumn("raw_payload", F.to_json(F.struct(*payload_cols), {"ignoreNullFields": "false"}))
        .withColumn("table_name", F.lit(table_name))
        .select(issue, "raw_payload", "quarantine_date", "table_name")
    )

    df_exploded = df_profiling.withColumn("issue_item", F.explode(F.col(issue)))\
            .withColumn("run_timestamp", F.col("issue_item")["run_time"])\
            .withColumn("severity", F.lit(severity))\
            .withColumn("rule_category", F.col("issue_item")["user_metadata"]["rule_category"])\
            .withColumn("rule_name", F.col("issue_item")["name"])\
            .withColumn("column_name", F.nullif(F.concat_ws(", ", F.col("issue_item")["columns"]), F.lit("")))\
            .withColumn("error_message", F.col("issue_item")["message"])\
            .withColumn("run_date", F.col("quarantine_date").cast("date"))\
            .select(
                "run_date",
                "run_timestamp",
                "table_name",
                "severity",
                "rule_category",
                "rule_name",
                "column_name",
                "error_message",
                "raw_payload",
            )

    return df_exploded


def process_stg_quarantine_detail(datasets, paths) -> DataFrame:
    summaries = []
    source_path, dest_path = paths[2], paths[3]

    for table_name, frequency in datasets:
        if frequency == "weekly" and not is_valid_weekend():
            continue
        path = f"{source_path}/{table_name}"
        summaries.append(create_issue_df("_errors", table_name, path))
        summaries.append(create_issue_df("_warnings", table_name, path))
    df_quarantine_detail = reduce(DataFrame.unionByName, summaries)

    df_quarantine_detail.write.mode("overwrite")\
        .option("replaceWhere", f"run_date = '{date.today()}'")\
        .save(f"{dest_path}/quarantine_detail")
    return df_quarantine_detail.count()