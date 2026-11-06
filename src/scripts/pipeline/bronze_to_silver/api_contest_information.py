from pyspark.sql.functions import col, trim, from_unixtime, to_date, transform, transform_values
from delta.tables import DeltaTable
from src.utility.config import BRONZE_DIR,SILVER_DIR

path_bronze_contest_infor = f"{BRONZE_DIR}contest"
path_silver_contest_infor = f"{SILVER_DIR}contest"


def extract_contest_infor_data_from_bronze(spark):
    delta_contest_infor = DeltaTable.forPath(spark, path_bronze_contest_infor)
    version_latest = delta_contest_infor.history(1).select("version").collect()[0][0]
    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest)
        .load(path_bronze_contest_infor)
    )
    return df


def transform_contest_infor_data_bronze(df):
    df_cleaned = (
        df.withColumn("title", trim(col("title")))
        .withColumn("startTime", from_unixtime(col("startTime")))
        .withColumn("date", to_date(col("startTime")))
        .withColumn("titleSlug", trim(col("titleSlug")))
        .withColumn("questions",transform(col("questions"), 
                                          lambda x: transform_values(x,lambda k,v: trim(v).cast("integer"))))
        .withColumnRenamed("titleSlug", "contest_id")
        .withColumnRenamed("startTime", "start_time")
        .withColumnRenamed("title", "contest_title")
    )
    df_cleaned.select("contest_id","contest_title","date","start_time","questions")
    return df_cleaned


def load_contest_infor_data_into_silver(spark, df_update_contest_infor):
    max_retries = 2
    for i in range(1, max_retries + 1):
        try:
            delta_silver_contest_infor = DeltaTable.forPath(
                spark, path_silver_contest_infor
            )

            delta_silver_contest_infor.alias("target").merge(
                source=df_update_contest_infor.alias("source"),
                condition="target.contest_id = source.contest_id",
            ).whenNotMatchedInsert(
                values={
                    "contest_id": "source.contest_id",
                    "contest_title": "source.contest_title",
                    "date": "source.date",
                    "start_time": "source.start_time",
                    "questions": "source.questions"
                }
            ).execute()
            return True
        except Exception as e:
            print(f"Error: {e}")
            print(f"Retry Merge data {i}/{max_retries}")
    return False


def process_bts_contest_information(spark):
    print("   --- Extract Contest Information data from Bronze layer ---")
    df_bronze_contest_infor = extract_contest_infor_data_from_bronze(spark)

    print("   --- Transform Contest Information data ---")
    df_update_contest_infor = transform_contest_infor_data_bronze(df_bronze_contest_infor)

    print("   --- Incremental load Contest Information data into Silver layer ---")
    is_write = load_contest_infor_data_into_silver(spark, df_update_contest_infor)

    if is_write:
        print(
            " ===== Successfully load Contest Information data into Silver layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Contest Information data into Silver layer"
        )