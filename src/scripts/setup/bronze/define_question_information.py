from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType
from src.config import BRONZE_DIR

path_quest_infor = f"{BRONZE_DIR}quest_infor"


def init_bronze_question_information(spark):
    try:
        # Define schema
        quest_infor_schema = StructType(
            [
                StructField("categoryTile", StringType(), True),
                StructField("difficulty", StringType(), True),
                StructField("questionFrontendId", StringType(), True),
                StructField("questionId", StringType(), True),
                StructField("title", StringType(), True),
                StructField("titleSlug", StringType(), True),
            ]
        )

        # Create Dataframe
        df_quest_infor = spark.createDataFrame(data=[], schema=quest_infor_schema)

        # Write Dataframe
        df_quest_infor.write.format("delta").save(path_quest_infor)
        print("   --- Create bronze question information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze question information")
        print(str(e).split("JVM stacktrace:")[0])
