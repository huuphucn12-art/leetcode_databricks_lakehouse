from pyspark.sql.functions import col, trim, when
from src.config import BRONZE_DIR, SILVER_DIR

path_bronze_quest_infor = f"{BRONZE_DIR}quest_infor"
path_silver_quest_infor = f"{SILVER_DIR}quest_infor"


def extract_data_bronze(spark):
    df = spark.read.format("delta").load(path_bronze_quest_infor)
    return df

def transform_data_bronze(df):
    df_cleaned = (
        df.withColumn("difficulty", trim(col("difficulty")))
        .withColumn(
            "difficulty",
            when(
                col("difficulty").isin(["Easy", "Hard", "Medium"]), col("difficulty")
            ).otherwise("Unknown"),
        )
        .withColumn("dislikes", when(col("dislikes") < 0, 0).otherwise(col("dislikes")))
        .withColumn("likes", when(col("likes") < 0, 0).otherwise(col("likes")))
        .withColumn(
            "questionFrontendId", trim(col("questionFrontendId")).cast("integer")
        )
        .withColumn("questionId", trim(col("questionId")).cast("integer"))
        .withColumn("title", trim(col("title")))
        .withColumn("titleSlug", trim(col("titleSlug")))
        .withColumn("total_ac", when(col("total_ac") < 0, 0).otherwise(col("total_ac")))
        .withColumn(
            "total_submitted",
            when(col("total_submitted") < 0, 0).otherwise(col("total_submitted")),
        )
        .withColumn("categoryTile", trim(col("categoryTile")))
        .withColumnRenamed("questionFrontendId", "question_frontend_id")
        .withColumnRenamed("questionId", "question_id")
        .withColumnRenamed("titleSlug", "question_title_slug")
        .withColumnRenamed("total_ac", "total_accepted")
        .withColumnRenamed("isPaidOnly", "is_premium")
        .withColumnRenamed("categoryTile", "category_title")
        .withColumnRenamed("title", "question_title")
    )
    return df_cleaned


def load_data_bronze_to_silver(df_update_quest_infor):
    # Full load Data
    max_retries = 2
    for i in range(1, max_retries + 1):
        try:
            df_update_quest_infor.write.format("delta").mode("overwrite").save(
                path_silver_quest_infor
            )
            return True
        except Exception as e:
            print(f"Error: {e}")
            print(f"Retry Load data {i}/{max_retries}")
    return False


def process_bts_question_infor(spark):
    print("  --- Extract Question information data from Bronze layer ---")
    df_bronze_quest_infor = extract_data_bronze(spark)

    print("  --- Transforma Question information data ---")
    df_update_quest_infor = transform_data_bronze(df_bronze_quest_infor)

    print("  --- Full load question infor data into Silver layer ---")
    is_write = load_data_bronze_to_silver(df_update_quest_infor)
    if is_write:
        print(
            " ===== Successfully wrote Question Information data to the silver layer =====\n"
        )
    else:
        print(
            "      !!! Get error while writing Question Information data to the silver layer"
        )
