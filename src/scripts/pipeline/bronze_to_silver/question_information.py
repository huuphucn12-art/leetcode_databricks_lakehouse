from pyspark.sql.functions import col, trim, when
from src.config import BRONZE_DIR, SILVER_DIR

path_bronze_quest_infor = f"{BRONZE_DIR}quest_infor"
path_silver_quest_infor = f"{SILVER_DIR}quest_infor"


def extract_quest_infor_data_from_bronze(spark):
    df = spark.read.format("delta").load(path_bronze_quest_infor)
    return df

def transform_quest_infor_data_bronze(df):
    df_cleaned = (
        df.withColumn("difficulty", trim(col("difficulty")))
        .withColumn(
            "difficulty",
            when(
                col("difficulty").isin(["Easy", "Hard", "Medium"]), col("difficulty")
            ).otherwise("Unknown"),
        )
        .withColumn(
            "questionFrontendId", trim(col("questionFrontendId")).cast("integer")
        )
        .withColumn("questionId", trim(col("questionId")).cast("integer"))
        .withColumn("title", trim(col("title")))
        .withColumn("titleSlug", trim(col("titleSlug")))
        .withColumn("categoryTile", trim(col("categoryTile")))
        .withColumnRenamed("questionFrontendId", "question_frontend_id")
        .withColumnRenamed("questionId", "question_id")
        .withColumnRenamed("titleSlug", "question_title_slug")
        .withColumnRenamed("categoryTile", "category_title")
        .withColumnRenamed("title", "question_title")
    )
    return df_cleaned


def load_quest_infor_data_into_silver(df_update_quest_infor):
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
    print("  --- Extract Question Information data from Bronze layer ---")
    df_bronze_quest_infor = extract_quest_infor_data_from_bronze(spark)

    print("  --- Transform Question Information data ---")
    df_update_quest_infor = transform_quest_infor_data_bronze(df_bronze_quest_infor)

    print("  --- Full load Question Information data into Silver layer ---")
    is_write = load_quest_infor_data_into_silver(df_update_quest_infor)
    if is_write:
        print(
            " ===== Successfully load Question Information data into Silver layer =====\n"
        )
    else:
        print(
            "      !!! Get error while writing Question Information data into Silver layer"
        )
