from delta.tables import DeltaTable
from src.utility.config import SILVER_DIR,GOLD_DIR

path_silver_submission = f"{SILVER_DIR}submission"
path_gold_dim_submission = f"{GOLD_DIR}dim_submission"
path_gold_dim_question = f"{GOLD_DIR}dim_question"
def extract_submission_data_silver(spark):
    delta_sub = DeltaTable.forPath(spark,path_silver_submission)
    latest_version = delta_sub.history().select("version").collect()[0][0]
    df_silver_sub = spark.read.format("delta")\
                    .option("readChangeFeed","true")\
                    .option("startingVersion",latest_version)\
                    .load(path_silver_submission)
    df_dim_question = spark.read.format("delta").load(path_gold_dim_question)

    return df_silver_sub,df_dim_question

def aggregate_dim_submission_data(df_silver_sub,df_dim_question):
    df_agg_final = df_silver_sub.alias("s").join(df_dim_question.alias("q"),"question_title_slug","left")\
                            .select("s.sub_id", "q.question_id", 
                                   "s.sub_date", "s.timestamp",
                                   "s.status_display", "s.language",
                                   "s.runtime_ms", "s.memory_mb")

    return df_agg_final

def load_dim_submission_data_into_gold(spark,df_update_sub):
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
        return False

def process_stg_submission_information(spark):
    print("   --- Extract Submission Information data from Silver layer ---")
    df_silver_submission, df_dim_question = extract_submission_data_silver(spark)

    print("   --- Aggregate Submission Information data ---")
    df_update_submission = aggregate_dim_submission_data(df_silver_submission, df_dim_question)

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
