from pyspark.sql.functions import col, trim, transform
from src.config import BRONZE_DIR, SILVER_DIR

path_bronze_quest_topic = f"{BRONZE_DIR}quest_topic"
path_silver_quest_topic = f"{SILVER_DIR}quest_topic"


def extract_quest_topic_data_from_bronze(spark):
    df = spark.read.format("delta").load(path_bronze_quest_topic)
    return df

def transform_quest_topic_data_bronze(df):
    df_cleaned = df.withColumn("questionId", col("questionId").cast("integer"))\
                    .withColumn("topicTags", transform(col("topicTags"), lambda x : trim(x)))\
                    .withColumnRenamed("questionId", "question_id")\
                    .withColumnRenamed("topicTags", "topic_tag")\
                    .select("question_id", "topic_tag")
    return df_cleaned


def load_quest_topic_data_into_silver(df_update_quest_topic):
    max_retries = 2
    for i in range(1, max_retries + 1):
        try:
            df_update_quest_topic.write.format("delta").mode("overwrite").save(path_silver_quest_topic)
            return True
        except Exception as e:
            print(f"Error: {e}")
            print(f"Retry Load data {i}/{max_retries}")
    return False


def process_bts_question_topic(spark):
    print("   --- Extract Question Topic data from Bronze layer ---")
    df_bronze_quest_topic = extract_quest_topic_data_from_bronze(spark)

    print("   --- Transform Question Topic data ---")
    df_update_quest_topic = transform_quest_topic_data_bronze(df_bronze_quest_topic)

    print("   --- Full load Question Topic data into Silver layer ---")
    is_write = load_quest_topic_data_into_silver(df_update_quest_topic)
    
    if is_write:
        print(
            " ===== Successfully load Question Topic data into Silver layer =====\n"
        )
    else:
        print(
            "       !!! Get error while writing Question Topic data into Silver layer"
        )