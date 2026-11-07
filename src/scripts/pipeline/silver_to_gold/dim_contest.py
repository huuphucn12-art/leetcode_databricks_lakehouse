from delta.tables import DeltaTable
from src.utility.config import SILVER_DIR,GOLD_DIR

path_silver_contest_infor = f"{SILVER_DIR}contest"
path_gold_dim_contest = f"{GOLD_DIR}dim_contest"

def extract_contest_infor_data_from_silver(spark):
    delta_silver_contest_infor = DeltaTable.forPath(spark,path_silver_contest_infor)
    version_contest_infor= delta_silver_contest_infor.history(1).collect()[0][0]
    df = spark.read.format("delta")\
        .option("readChangeFeed","true")\
        .option("startingVersion",version_contest_infor)\
        .load(path_silver_contest_infor)
    return df

def aggregate_dim_contest_infor_data(df_silver_contest_detail):
    df_final = df_silver_contest_detail.select("contest_id","contest_title",
                                               "start_time","questions")
    return df_final 

def load_dim_contest_infor_data_into_gold(spark,df_agg_dim_contest):
    try:
        delta_dim_contest=DeltaTable.forPath(spark,path_gold_dim_contest)

        delta_dim_contest.alias("target").merge(
                source=df_agg_dim_contest.alias("source"),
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
    except:
        return False
def process_stg_contest_information(spark):
    print("   --- Extract Contest Information data from Silver layer ---")
    df_silver_contest_infor = extract_contest_infor_data_from_silver(spark)

    print("   --- Aggregate Contest Information data ---")
    df_agg_contest_infor = aggregate_dim_contest_infor_data(df_silver_contest_infor)

    print("   --- Incremental load Contest Information data into Gold layer ---")
    is_write = load_dim_contest_infor_data_into_gold(spark,df_agg_contest_infor)

    if is_write:
        print(" ===== Successfully load Contest Information data into Gold layer =====\n")
    else:
        print(" !!! Get error while merging Contest Information data into Gold layer\n")

