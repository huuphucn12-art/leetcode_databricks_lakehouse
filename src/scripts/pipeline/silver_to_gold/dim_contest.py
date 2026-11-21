from delta.tables import DeltaTable


def extract_contest_infor_data_from_silver(spark, path_silver):
    delta_silver_contest_infor = DeltaTable.forPath(spark, path_silver)
    version_contest_infor= delta_silver_contest_infor.history(1).collect()[0][0]
    df = spark.read.format("delta")\
        .option("readChangeFeed","true")\
        .option("startingVersion",version_contest_infor)\
        .load(path_silver)
    return df

def aggregate_dim_contest_infor_data(df_silver_contest_detail):
    df_final = df_silver_contest_detail.select("contest_id","contest_title",
                                               "start_time","questions")
    return df_final 

def load_dim_contest_infor_data_into_gold(spark, df_agg_dim_contest, path_gold):
    try:
        delta_dim_contest=DeltaTable.forPath(spark, path_gold)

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
def process_stg_contest_information(spark, path_silver, path_gold):
    print("   --- Extract Contest Information data from Silver layer ---")
    df_silver_contest_infor = extract_contest_infor_data_from_silver(spark, path_silver)

    print("   --- Aggregate Contest Information data ---")
    df_agg_contest_infor = aggregate_dim_contest_infor_data(df_silver_contest_infor)

    print("   --- Incremental load Contest Information data into Gold layer ---")
    is_write = load_dim_contest_infor_data_into_gold(spark, df_agg_contest_infor, path_gold)

    if is_write:
        print(" ===== Successfully load Contest Information data into Gold layer =====\n")
    else:
        print(" !!! Get error while merging Contest Information data into Gold layer\n")

