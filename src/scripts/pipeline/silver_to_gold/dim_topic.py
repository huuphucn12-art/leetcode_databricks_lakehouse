def extract_quest_topic_data_from_silver(spark, path_silver):
    df=spark.read.format("delta").load(path_silver)
    return df

def aggregate_dim_topic_data(df_silver_quest_topic):
    df_agg_quest_topic = df_silver_quest_topic.select("question_id","topic_tag")
    return df_agg_quest_topic

def load_dim_topic_data_into_gold(df_agg_quest_topic, path_gold):
    try:
        df_agg_quest_topic.write.format("delta").mode("overwrite")\
                            .save(path_gold)
        return True
    except:
        return False

def process_stg_question_topic(spark, path_silver, path_gold):
    print("   --- Extract Question Topic data from Silver layer ---")
    df_silver_quest_topic = extract_quest_topic_data_from_silver(spark, path_silver)

    print("   --- Aggregate Question Topic data ---")
    df_agg_quest_topic = aggregate_dim_topic_data(df_silver_quest_topic)

    print("   --- Full load Question Topic data into Gold layer ---")
    is_write = load_dim_topic_data_into_gold(df_agg_quest_topic, path_gold)

    if is_write:
        print(" ===== Successfully load Question Topic data into Gold layer =====\n")
    else:
        print(" !!! Get error while merging Question Topic data into Gold layer\n")
