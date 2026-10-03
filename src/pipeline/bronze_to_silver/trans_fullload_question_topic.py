from pyspark.sql.functions import col, trim, explode_outer
from src.config import BRONZE_DIR, SILVER_DIR

# Định nghĩa các biến cấu hình đường dẫn
path_bronze_quest_topic = f"{BRONZE_DIR}quest_topic"
path_silver_quest_topic = f"{SILVER_DIR}quest_topic"


def extract_data_bronze(spark):
    df = spark.read.format("delta").load(path_bronze_quest_topic)
    return df

def transform_data_bronze(df):
    df_cleaned = (
        df.withColumn("questionId", col("questionId").cast("integer"))
        .withColumn("topicTags", explode_outer(col("topicTags")))
        .withColumn("topicTags", trim(col("topicTags")))
        .withColumnRenamed("questionId", "question_id")
        .withColumnRenamed("topicTags", "topic_tag")
        .select("question_id", "topic_tag")
    )
    return df_cleaned


def load_data_bronze_to_silver(df_update_quest_topic):
    max_retries = 2
    for i in range(1, max_retries + 1):
        try:
            df_update_quest_topic.write.format("delta").mode("overwrite").save(
                path_silver_quest_topic
            )
            return True
        except Exception as e:
            print(f"Error: {e}")
            print(f"Retry Load data {i}/{max_retries}")
    return False


def process_bts_question_topic(spark):
    print("   --- Extract Question topic data from Bronze layer ---")
    df_bronze_quest_topic = extract_data_bronze(spark)

    print("   --- Transform Question topic data ---")
    df_update_quest_topic = transform_data_bronze(df_bronze_quest_topic)

    print("   --- Full load Question topic data into Silver layer ---")
    is_write = load_data_bronze_to_silver(df_update_quest_topic)
    
    if is_write:
        print(
            " ===== Successfully wrote Question Topic data to the silver layer =====\n"
        )
    else:
        print(
            "       !!! Get error while writing Question Topic data to the silver layer"
        )