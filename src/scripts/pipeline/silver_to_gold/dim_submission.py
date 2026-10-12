from delta.tables import DeltaTable
from src.config import SILVER_DIR, GOLD_DIR

path_silver_submission = f"{SILVER_DIR}submission"
path_gold_dim_submission = f"{GOLD_DIR}dim_submission"

def extract_submission_data_silver(spark):
    delta_sub = DeltaTable.forPath(spark,path_silver_submission)
    latest_version = delta_sub.history().select("version").collect()[0][0]
    df_silver_sub = spark.read.format("delta")\
                    .option("readChangeFeed","true")\
                    .option("startingVersion",latest_version)\
                    .load(path_silver_submission)
    return df_silver_sub

def aggregate_dim_submission_data(df_silver_sub):
    df_update_sub = df_silver_sub.select("sub_id", "question_id", 
                                   "sub_date", "timestamp",
                                   "status_display", "language",
                                   "runtime_ms", "memory_mb")
    return df_update_sub

def load_dim_submission_data_into_gold(spark,df_update_sub):
    max_retries = 2
    for i in range(1,max_retries+1):
        try:

            df_gold_submission = DeltaTable.forPath(spark,path_gold_dim_submission)

            df_gold_submission.alias("target").merge(
                source = df_update_sub.alias("source"),
                condition = "target.sub_id = source.sub_id"
            ).whenNotMatchedInsert(
                values={
                    "sub_id" : "source.sub_id",
                    "question_id" : "source.question_id",
                    "sub_date" : "source.sub_date",
                    "timestamp" : "source.timestamp",
                    "status_display" : "source.status_display",
                    "language" : "source.language",
                    "runtime_ms" : "source.runtime_ms",
                    "memory_mb" : "source.memory_mb",
                }
            ).execute()
            return True
        except Exception as e:
            print(f"Error: {str(e).split("JVM stacktrace:")[0]}")
            print(f"Retry Merge data {i}/{max_retries}")
    return False

def process_stg_submission_information(spark):
    print("   --- Extract Submission Information data from Silver layer ---")
    df_silver_submission = extract_submission_data_silver(spark)

    print("   --- Aggregate Submission Information data ---")
    df_update_submission = aggregate_dim_submission_data(df_silver_submission)

    print("   --- Incremental load Submission Information data into Gold layer ---")
    is_write = load_dim_submission_data_into_gold(spark, df_update_submission)

    if is_write:
        print(
            " ===== Successfully load Submission Information data into Gold layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Submission Information data into Gold layer"
        )
