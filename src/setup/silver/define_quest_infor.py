from src.config import SILVER_DIR
from pyspark.sql.types import (
    StructField,
    StructType,
    StringType,
    IntegerType,
    BooleanType,
    LongType,
)

path_quest_infor = f"{SILVER_DIR}quest_infor"


def init_silver_quest_infor(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_quest_infor)

        # Define schema
        quest_infor_schema = StructType(
            [
                StructField("question_id", IntegerType(), False),
                StructField("question_frontend_id", IntegerType(), False),
                StructField("question_title", StringType(), False),
                StructField("question_title_slug", StringType(), False),
                StructField("category_title", StringType(), False),
                StructField("difficulty", StringType(), False),
                StructField("is_premium", BooleanType(), False),
                StructField("likes", LongType(), True),
                StructField("dislikes", LongType(), True),
                StructField("total_accepted", LongType(), True),
                StructField("total_submitted", LongType(), True),
            ]
        )

        # Create Dataframe
        df_silver_quest_infor = spark.createDataFrame(
            data=[], schema=quest_infor_schema
        )

        # Write Dataframe
        df_silver_quest_infor.write.format("delta").mode("overwrite").save(
            path_quest_infor
        )
        print("   --- Create silver quest infor successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver quest infor")
        print(e)
