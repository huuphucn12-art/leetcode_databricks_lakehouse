from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType
from src.config import BRONZE_DIR

path_quest_infor = f"{BRONZE_DIR}quest_infor"


def init_bronze_question_information(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_quest_infor)

        # Define schema
        quest_infor_schema = StructType(
            [
                StructField("categoryTile", StringType(), True),
                StructField("difficulty", StringType(), True),
                StructField("dislikes", LongType(), True),
                StructField("isPaidOnly", BooleanType(), True),
                StructField("likes", LongType(), True),
                StructField("questionFrontendId", StringType(), True),
                StructField("questionId", StringType(), True),
                StructField("title", StringType(), True),
                StructField("titleSlug", StringType(), True),
                StructField("total_ac", LongType(), True),
                StructField("total_submitted", LongType(), True),
            ]
        )

        # Create Dataframe
        df_quest_infor = spark.createDataFrame(data=[], schema=quest_infor_schema)

        # Write Dataframe
        df_quest_infor.write.format("delta").save(path_quest_infor)
        print("   --- Create bronze question information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze question information")
        print(e)
