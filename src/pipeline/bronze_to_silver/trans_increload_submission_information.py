from pyspark.sql.functions import col, trim, from_unixtime, to_date, lag, unix_timestamp, when
from pyspark.sql import Window
from delta.tables import DeltaTable
from src.config import BRONZE_DIR, SILVER_DIR

path_bronze_sub_infor = f"{BRONZE_DIR}sub_infor"
path_silver_sub_infor = f"{SILVER_DIR}sub_infor"


def extract_data_bronze(spark):
    delta_sub_infor = DeltaTable.forPath(spark, path_bronze_sub_infor)
    version_latest = delta_sub_infor.history(1).select("version").collect()[0][0]
    
    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest)
        .load(path_bronze_sub_infor)
    )
    return df


def transform_data_bronze(df):
    win_pre = Window.partitionBy("question_id").orderBy("timestamp")
    
    df_cleaned = (
        df.withColumn("status_display", trim(col("status_display")))
        .withColumnRenamed("id", "sub_id")
        .withColumn("timestamp", from_unixtime(col("timestamp")))
        .withColumn("date", to_date(col("timestamp")))
        .withColumnRenamed("date", "sub_date")
    )
    
    df_final = (
        df_cleaned.withColumn("pre_time", lag("timestamp").over(win_pre))
        .withColumn("pre_status", lag("status_display").over(win_pre))
        .withColumn(
            "flag",
            when(
                (col("status_display") == "Accepted") & 
                (col("pre_status") == "Accepted") & 
                ((unix_timestamp(col("timestamp")) - unix_timestamp(col("pre_time"))) <= 60), 
                1
            ).otherwise(0)
        )
        .where(col("flag") == 0)
        .select("sub_id", "question_id", "timestamp", "status_display", "sub_date")
    )
    
    return df_final


def load_data_bronze_to_silver(spark, df_update_sub_infor):
    max_retries = 2
    for i in range(1, max_retries + 1):
        try:
            delta_silver_sub_infor = DeltaTable.forPath(spark, path_silver_sub_infor)
            
            delta_silver_sub_infor.alias("target")\
                .merge(
                    source=df_update_sub_infor.alias("source"),
                    condition="target.sub_id = source.sub_id"
                )\
                .whenNotMatchedInsert(values={
                    "sub_id": "source.sub_id",
                    "question_id": "source.question_id",
                    "sub_date": "source.sub_date",
                    "timestamp": "source.timestamp",
                    "status_display": "source.status_display"
                })\
                .execute()
            return True
        except Exception as e:
            print(f"Error: {e}")
            print(f"Retry Merge data {i}/{max_retries}")
    return False


def process_bts_sub_infor(spark):
    print("   --- Extract Submission Information data from Bronze layer ---")
    df_bronze_sub_infor = extract_data_bronze(spark)

    print("   --- Transform Submission Information data ---")
    df_update_sub_infor = transform_data_bronze(df_bronze_sub_infor)

    print("   --- Incremental load Submission Information data into Silver layer ---")
    is_write = load_data_bronze_to_silver(spark, df_update_sub_infor)
    
    if is_write:
        print(
            " ===== Successfully load Submission Information data to the silver layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Submission Information data to the silver layer"
        )