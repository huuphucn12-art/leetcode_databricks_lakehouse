from delta.tables import DeltaTable


def extract_quest_daily_data_from_silver(spark, path_silver):
    delta_silver_quest_daily = DeltaTable.forPath(spark, path_silver)
    version_quest_daily = delta_silver_quest_daily.history(1).collect()[0][0]

    df = spark.read.format("delta")\
        .option("readChangeFeed","true")\
        .option("startingVersion",version_quest_daily)\
        .load(path_silver)
    return df

def aggregate_dim_daily_data(df_silver_quest_daily):
    df_final = df_silver_quest_daily.select("question_id","date")
    return df_final 

def load_dim_daily_data_into_gold(spark, df_agg_dim_daily, path_gold):
    try:
        dim_daily=DeltaTable.forPath(spark, path_gold)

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

def process_stg_question_daily(spark, path_silver, path_gold):
    print("   --- Extract Question Daily data from Silver layer ---")
    df_silver_quest_daily = extract_quest_daily_data_from_silver(spark, path_silver)

    print("   --- Aggregate Question Daily data ---")
    df_agg_quest_daily = aggregate_dim_daily_data(df_silver_quest_daily)

    print("   --- Incremental load Question Daily data into Gold layer ---")
    is_write = load_dim_daily_data_into_gold(spark, df_agg_quest_daily, path_gold)

    if is_write:
        print(" ===== Successfully load Question Daily data into Gold layer =====\n")
    else:
        print(" !!! Get error while merging Question Daily data into Gold layer\n")

