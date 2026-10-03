from pyspark.sql.functions import col, trim, explode_outer
from delta.tables import DeltaTable
from src.config import BRONZE_DIR, SILVER_DIR

# Định nghĩa các biến cấu hình đường dẫn
path_bronze_contest_detail = f"{BRONZE_DIR}contest_detail"
path_silver_contest_detail = f"{SILVER_DIR}contest_detail"


def extract_data_bronze(spark):
    delta_contest_detail = DeltaTable.forPath(spark, path_bronze_contest_detail)
    version_latest = delta_contest_detail.history(1).select("version").collect()[0][0]
    
    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest)
        .load(path_bronze_contest_detail)
    )
    return df


def transform_data_bronze(df):
    df_cleaned = (
        df.withColumn("titleSlug", trim(col("titleSlug")))
        .withColumnRenamed("titleSlug", "contest_id")
        .withColumn("questions", explode_outer(col("questions")))
        .withColumn("question_id", trim(col("questions")["question_id"]).cast("integer"))
        .withColumn("credit", trim(col("questions")["credit"]).cast("integer"))
        .withColumn("question_title_slug", trim(col("questions")["titleSlug"]))
        .select("contest_id", "question_id", "credit", "question_title_slug")
    )
    return df_cleaned


def load_data_bronze_to_silver(spark, df_update_contest_detail):
    max_retries = 2
    for i in range(1, max_retries + 1):
        try:
            delta_silver_contest_detail = DeltaTable.forPath(spark, path_silver_contest_detail)
            
            (
                delta_silver_contest_detail.alias("target")
                .merge(
                    source=df_update_contest_detail.alias("source"),
                    condition="target.contest_id = source.contest_id" 
                )
                .whenNotMatchedInsert(
                    values={
                        "contest_id": "source.contest_id",
                        "question_id": "source.question_id",
                        "credit": "source.credit",
                        "question_title_slug": "source.question_title_slug"
                    }
                )
                .execute()
            )
            return True
        except Exception as e:
            print(f"Error: {e}")
            print(f"Retry Merge data {i}/{max_retries}")
    return False


def process_bts_contest_detail(spark):
    print("   --- Extract Contest Detail data from Bronze layer ---")
    df_bronze_contest_detail = extract_data_bronze(spark)

    print("   --- Transform Contest Detail data ---")
    df_update_contest_detail = transform_data_bronze(df_bronze_contest_detail)

    print("   --- Incremental load Contest Detail data into Silver layer ---")
    is_write = load_data_bronze_to_silver(spark, df_update_contest_detail)
    
    if is_write:
        print(
            " ===== Successfully load Contest Detail data to the silver layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Contest Detail data to the silver layer"
        )