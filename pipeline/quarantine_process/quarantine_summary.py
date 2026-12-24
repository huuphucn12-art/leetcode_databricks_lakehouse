from datetime import date, datetime
from functools import reduce
from pyspark.sql import DataFrame, functions as F
from delta.tables import DeltaTable
from databricks.sdk.runtime import spark
from utility.times import is_valid_weekend

def get_latest_version_info(path:str) -> dict:
    rows = DeltaTable.forPath(spark, path).history()\
        .where((F.col("operation") == "MERGE") & (F.col("timestamp").cast("date")==date.today()))\
        .orderBy(F.col("version").desc())\
        .select("timestamp", "operationMetrics", "version").limit(1).collect()
    if not rows:
        return {}
    else:
        return {"timestamp": rows[0]["timestamp"],
            "metrics": rows[0]["operationMetrics"], 
            "version": rows[0]["version"]}
    
def create_table_summary(dataset_name,paths):
    bronze_storage_path, silver_storage_path, silver_quarantine_path = paths
    df_quality_metrics =spark.read.load(f"{silver_quarantine_path}/{dataset_name}")\
            .where(F.col("quarantine_date") == date.today())\
            .select("quarantine_date", "_errors","_warnings")\
            .groupBy("quarantine_date")\
            .agg(
                F.sum(F.when(F.size(F.col("_errors")) > 0, 1).otherwise(0)).alias(
                    "error_records"
                ),
                F.sum(F.when(F.size(F.col("_warnings")) > 0, 1).otherwise(0)).alias(
                    "warn_records"
                ),
            )
    
    quality_rows = df_quality_metrics.limit(1).collect()
    if quality_rows:
        quality = quality_rows[0]
        run_date = quality["quarantine_date"]
        error_records = quality["error_records"]
        warn_records = quality["warn_records"]
    else:
        run_date = date.today()
        error_records = 0
        warn_records = 0

    bronze_info = get_latest_version_info(f"{bronze_storage_path}/{dataset_name}")
    silver_info = get_latest_version_info(f"{silver_storage_path}/{dataset_name}")
    total_ingested = bronze_info.get("metrics",{}).get("numSourceRows",0)
    valid_records = silver_info.get("metrics",{}).get("numSourceRows",0)
    run_timestamp = silver_info.get("timestamp",datetime.now())

    return spark.createDataFrame([(dataset_name,)], ["table_name"]).select(
        F.lit(run_date).cast("date").alias("run_date"),
        F.lit(run_timestamp).cast("timestamp").alias("run_timestamp"),
        F.col("table_name"),
        F.lit(total_ingested).cast("long").alias("total_ingested"),
        F.lit(valid_records).cast("long").alias("valid_records"),
        F.lit(error_records).cast("long").alias("error_records"),
        F.lit(warn_records).cast("long").alias("warn_records"),
    )
def process_stg_quarantine_summary(datasets,paths):
    summaries = []
    source_path,dest_path = paths[:3],paths[3]

    for dataset_name, frequency in datasets:
        if frequency == "weekly" and not is_valid_weekend():
            continue
        summary = create_table_summary(dataset_name,source_path)
        summaries.append(summary)
    df_batch_summary = reduce(DataFrame.unionByName, summaries)

    df_batch_summary.write.mode("overwrite")\
        .option("replaceWhere", f"run_date = '{date.today()}'")\
        .save(f"{dest_path}/quarantine_summary")
    return df_batch_summary.count()