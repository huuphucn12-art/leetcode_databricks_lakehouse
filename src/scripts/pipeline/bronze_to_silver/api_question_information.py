from pyspark.sql.functions import col, trim, when
from delta.tables import DeltaTable
from src.utility.config import BRONZE_DIR,SILVER_DIR

path_bronze_quest_infor = f"{BRONZE_DIR}quest_infor"
path_silver_quest_infor = f"{SILVER_DIR}quest_infor"


def extract_quest_infor_data_from_bronze(spark):
    delta_quest_infor = DeltaTable.forPath(spark, path_bronze_quest_infor)
    version_latest = delta_quest_infor.history(1).select("version").collect()[0][0]
    
    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest)
        .load(path_bronze_quest_infor)
    )
    return df

def transform_quest_infor_data_bronze(df_bronze_quest_infor):
    df_trim_cast = df_bronze_quest_infor.withColumn("difficulty", trim(col("difficulty")))\
                    .withColumn("questionFrontendId", trim(col("questionFrontendId")).cast("integer"))\
                    .withColumn("questionId", trim(col("questionId")).cast("integer"))\
                    .withColumn("title", trim(col("title")))\
                    .withColumn("titleSlug", trim(col("titleSlug")))\
                    .withColumn("categoryTitle", trim(col("categoryTitle")))

    df_filter = df_trim_cast.withColumn(
            "difficulty",when(col("difficulty").isin(["Easy", "Hard", "Medium"]), col("difficulty")).otherwise("Unknown")
        )
    
    df_rename = df_filter.withColumnRenamed("questionFrontendId", "question_frontend_id")\
        .withColumnRenamed("questionId", "question_id")\
        .withColumnRenamed("titleSlug", "question_title_slug")\
        .withColumnRenamed("categoryTitle", "category_title")\
        .withColumnRenamed("title", "question_title")

    df_final = df_rename.select("question_id", "question_frontend_id",
                                "question_title","question_title_slug",
                                "category_title","difficulty")
    
    return df_final 

def load_quest_infor_data_into_silver(spark,df_trans_quest_infor):
    try:
        delta_silver_quest_infor = DeltaTable.forPath(spark, path_silver_quest_infor)
        (
            delta_silver_quest_infor.alias("target").merge(
                source=df_trans_quest_infor.alias("source"), 
                condition="target.question_id = source.question_id"
            )
            .whenNotMatchedInsert(
                values={
                    "question_id": "source.question_id",
                    "question_frontend_id": "source.question_frontend_id",
                    "question_title": "source.question_title",
                    "question_title_slug": "source.question_title_slug",
                    "category_title":"source.category_title",
                    "difficulty": "source.difficulty"
                }
            )
            .execute()
        )
        return True
    except:
        return False


def process_bts_question_information(spark):
    print("  --- Extract Question Information data from Bronze layer ---")
    df_bronze_quest_infor = extract_quest_infor_data_from_bronze(spark)

    print("  --- Transform Question Information data ---")
    df_trans_quest_infor = transform_quest_infor_data_bronze(df_bronze_quest_infor)

    print("  --- Incremental load Question Information data into Silver layer ---")
    is_write = load_quest_infor_data_into_silver(spark,df_trans_quest_infor)
    if is_write:
        print(" ===== Successfully load Question Information data into Silver layer =====\n")
    else:
        print(" !!! Get error while writing Question Information data into Silver layer")