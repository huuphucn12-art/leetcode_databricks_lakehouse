from pyspark.sql.functions import col, trim, transform

def extract_quest_topic_data_from_bronze(spark,path_bronze):
    df = spark.read.format("delta").load(path_bronze)
    return df

def transform_quest_topic_data_bronze(df_bronze_quest_topic):
    df_trim_cast = df_bronze_quest_topic.withColumn("questionId", col("questionId").cast("integer"))\
                    .withColumn("topicTags", transform(col("topicTags"),lambda x: trim(x["name"])))
    
    df_rename = df_trim_cast.withColumnRenamed("questionId", "question_id")\
                    .withColumnRenamed("topicTags", "topic_tag")
    
    df_final = df_rename.select("question_id", "topic_tag")
    
    return df_final

def load_quest_topic_data_into_silver(df_trans_quest_topic,path_silver):
    try:
        df_trans_quest_topic.write.format("delta").mode("overwrite").save(path_silver)
        return True
    except:
        return False


def process_bts_question_topic(spark, path_bronze, path_silver):
    print("   --- Extract Question Topic data from Bronze layer ---")
    df_bronze_quest_topic = extract_quest_topic_data_from_bronze(spark,path_bronze)

    print("   --- Transform Question Topic data ---")
    df_trans_quest_topic = transform_quest_topic_data_bronze(df_bronze_quest_topic)

    print("   --- Full load Question Topic data into Silver layer ---")
    is_write = load_quest_topic_data_into_silver(df_trans_quest_topic,path_silver)
    
    if is_write:
        print(" ===== Successfully load Question Topic data into Silver layer =====\n")
    else:
        print(" !!! Get error while writing Question Topic data into Silver layer\n")