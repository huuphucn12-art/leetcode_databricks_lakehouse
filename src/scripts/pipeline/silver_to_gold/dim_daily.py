from delta.tables import DeltaTable
from src.utility.config import SILVER_DIR,GOLD_DIR

path_silver_quest_daily = f"{SILVER_DIR}quest_daily"
path_gold_dim_daily = f"{GOLD_DIR}dim_daily"

def extract_quest_daily_data_from_silver(spark):
    delta_silver_quest_daily = DeltaTable.forPath(spark,path_silver_quest_daily)
    version_quest_daily = delta_silver_quest_daily.history(1).collect()[0][0]

    df = spark.read.format("delta")\
        .option("readChangeFeed","true")\
        .option("startingVersion",version_quest_daily)\
        .load(path_silver_quest_daily)
    return df

def aggregate_dim_daily_data(df_silver_quest_daily):
    df_final = df_silver_quest_daily.select("question_id","date")
    return df_final 

def load_dim_daily_data_into_gold(spark, df_agg_dim_daily):
    try:
        dim_daily=DeltaTable.forPath(spark,path_gold_dim_daily)

        dim_daily.alias("target").merge(
                source=df_agg_dim_daily.alias("source"),
                condition="target.date = source.date"
        )\
        .whenNotMatchedInsert(values={
                "question_id" : "source.question_id",
                "date": "source.date",
        })\
        .execute()
        return True
    except:
        return False

def process_stg_question_daily(spark):
    print("   --- Extract Question Daily data from Silver layer ---")
    df_silver_quest_daily = extract_quest_daily_data_from_silver(spark)

    print("   --- Aggregate Question Daily data ---")
    df_agg_quest_daily = aggregate_dim_daily_data(df_silver_quest_daily)

    print("   --- Incremental load Question Daily data into Gold layer ---")
    is_write = load_dim_daily_data_into_gold(spark,df_agg_quest_daily)

    if is_write:
        print(" ===== Successfully load Question Daily data into Gold layer =====\n")
    else:
        print(" !!! Get error while merging Question Daily data into Gold layer\n")

