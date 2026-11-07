from src.utility.config import SILVER_DIR,GOLD_DIR

path_silver_quest_topic = f"{SILVER_DIR}quest_topic"
path_gold_dim_topic = f"{GOLD_DIR}dim_topic"

def extract_quest_topic_data_from_silver(spark):
    df=spark.read.format("delta").load(path_silver_quest_topic)
    return df

def aggregate_dim_topic_data(df_silver_quest_topic):
    df_agg_quest_topic = df_silver_quest_topic.select("question_id","topic_tag")
    return df_agg_quest_topic

def load_dim_topic_data_into_gold(df_agg_quest_topic):
    try:
        df_agg_quest_topic.write.format("delta").mode("overwrite")\
                            .save(path_gold_dim_topic)
        return True
    except:
        return False

def process_stg_question_topic(spark):
    print("   --- Extract Question Topic data from Silver layer ---")
    df_silver_quest_topic = extract_quest_topic_data_from_silver(spark)

    print("   --- Aggregate Question Topic data ---")
    df_agg_quest_topic = aggregate_dim_topic_data(df_silver_quest_topic)

    print("   --- Full load Question Topic data into Gold layer ---")
    is_write = load_dim_topic_data_into_gold(df_agg_quest_topic)

    if is_write:
        print(" ===== Successfully load Question Topic data into Gold layer =====\n")
    else:
        print(" !!! Get error while merging Question Topic data into Gold layer\n")
