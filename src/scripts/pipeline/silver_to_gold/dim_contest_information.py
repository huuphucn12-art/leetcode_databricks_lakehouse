from pyspark.sql.functions import col,row_number,when
from delta.tables import DeltaTable
from src.config import SILVER_DIR, GOLD_DIR

path_silver=f"{SILVER_DIR}contest_infor"
path_gold=f"{GOLD_DIR}dim_contest"

# Read file
def extract_data_from_silver(spark):
    delta_silver_contest_infor=DeltaTable.forPath(spark,path_silver)
    version_contest_infor=delta_silver_contest_infor.history(1).collect()[0][0]
    df_silver_contest_infor=spark.read.format("delta")\
        .option("readChangeFeed","true")\
        .option("startingVersion",version_contest_infor)\
        .load(path_silver)
    return df_silver_contest_infor

def aggregate_data(df_silver_contest_detail):
    df_cleaned_contest=df_silver_contest_detail.select("contest_id","contest_title",
                                               "start_time","questions")
    return df_cleaned_contest

def load_data_to_gold(spark,update_dim_contest):
    max_retries = 2
    for i in range(1,max_retries+1):
        try:
            dim_contest=DeltaTable.forPath(spark,path_gold)

            dim_contest.alias("target").merge(
                    source=update_dim_contest.alias("source"),
                    condition="target.contest_id = source.contest_id"
            )\
            .whenNotMatchedInsert(values={
                "contest_id": "source.contest_id",
                "contest_title": "source.contest_title",
                "start_time": "source.start_time",
                "questions": "source.questions"
            })\
            .execute()
            return True
        except Exception as e:
            print(f"Error: {str(e).split("JVM stacktrace:")[0]}")
            print(f"Retry Merge data {i}/{max_retries}")
    return False
def stg_contest_information(spark):
    print("   --- Extract Contest Information data from Silver layer ---")
    df_silver_contest_infor = extract_data_from_silver(spark)

    print("   --- Aggregate Contest Information data ---")
    df_update_contest_infor = aggregate_data(df_silver_contest_infor)

    print("   --- Incremental load Contest Information data into Gold layer ---")
    is_write = load_data_to_gold(spark,df_update_contest_infor)

    if is_write:
        print(
            " ===== Successfully load Contest Information data to the Gold layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Contest Information data to the Gold layer"
        )

