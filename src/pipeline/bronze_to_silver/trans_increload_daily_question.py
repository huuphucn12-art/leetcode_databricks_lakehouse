from pyspark.sql.functions import col, trim
from delta.tables import DeltaTable
from src.config import BRONZE_DIR, SILVER_DIR

# Định nghĩa các biến cấu hình đường dẫn
path_bronze_quest_daily = f"{BRONZE_DIR}quest_daily"
path_silver_quest_daily = f"{SILVER_DIR}quest_daily"


def extract_data_bronze(spark):
    delta_quest_daily = DeltaTable.forPath(spark, path_bronze_quest_daily)
    version_latest = delta_quest_daily.history(1).select("version").collect()[0][0]
    
    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest)
        .load(path_bronze_quest_daily)
    )
    return df


def transform_data_bronze(df):
    df_cleaned = (
        df.withColumn("questionId", trim(col("questionId")).cast("integer"))
        .withColumn("title", trim(col("title")))
        .withColumn("date", trim(col("date")).cast("date"))
        .withColumnRenamed("questionId", "question_id")
        .withColumnRenamed("title", "question_title")
    )
    return df_cleaned


def load_data_bronze_to_silver(spark, df_update_quest_daily):
    max_retries = 2
    for i in range(1, max_retries + 1):
        try:
            delta_silver_quest_daily = DeltaTable.forPath(spark, path_silver_quest_daily)
            
            (
                delta_silver_quest_daily.alias("target").merge(
                    source=df_update_quest_daily.alias("source"), 
                    condition="target.date = source.date"
                )
                .whenNotMatchedInsert(
                    values={
                        "question_id": "source.question_id",
                        "question_title": "source.question_title",
                        "date": "source.date",
                        "year": "source.year"
                    }
                )
                .execute()
            )
            return True
        except Exception as e:
            print(f"Error: {e}")
            print(f"Retry Merge data {i}/{max_retries}")
    return False


def process_bts_question_daily(spark):
    print("   --- Extract Question daily data from Bronze layer ---")
    df_bronze_quest_daily = extract_data_bronze(spark)

    print("   --- Transform Question daily data ---")
    df_update_quest_daily = transform_data_bronze(df_bronze_quest_daily)

    print("   --- Incremental load Question daily data into Silver layer ---")
    is_write = load_data_bronze_to_silver(spark, df_update_quest_daily)
    
    if is_write:
        print(
            " ===== Successfully Load Question Daily data to the silver layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Question Daily data to the silver layer"
        )