from src.config import SILVER_DIR, GOLD_DIR

path_silver = f"{SILVER_DIR}quest_topic"
path_gold = f"{GOLD_DIR}dim_topic"

def extract_data_from_silver(spark):
    df_silver_quest_topic=spark.read.format("delta")\
                                .load(path_silver)
    return df_silver_quest_topic

def aggregate_data(df_silver_quest_topic):
    df_dim_topic=df_silver_quest_topic.select("question_id","topic_tag")
    return df_dim_topic

def load_data_to_gold(df_dim_topic):
    try:
        df_dim_topic.write.format("delta").mode("overwrite")\
                            .save(path_gold)
        return True
    except:
        return False

def stg_question_topic(spark):
    print("   --- Extract Question Topic data from Silver layer ---")
    df_silver_quest_topic = extract_data_from_silver(spark)

    print("   --- Aggregate Question Topic data ---")
    df_update_quest_topic = aggregate_data(df_silver_quest_topic)

    print("   --- Full load Question Topic data into Gold layer ---")
    is_write = load_data_to_gold(df_update_quest_topic)

    if is_write:
        print(
            " ===== Successfully load Question Topic data to the Gold layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Question Topic data to the Gold layer"
        )
