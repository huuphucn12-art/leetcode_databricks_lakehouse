from src.utility.config import SILVER_DIR
from pyspark.sql.types import StructField, StructType, StringType, IntegerType

path_quest_infor = f"{SILVER_DIR}quest_infor"


def init_silver_question_information(spark):
    try:
        # Define schema
        quest_infor_schema = StructType(
            [
                StructField("question_id", IntegerType(), False),
                StructField("question_frontend_id", IntegerType(), False),
                StructField("question_title", StringType(), False),
                StructField("question_title_slug", StringType(), False),
                StructField("category_title", StringType(), False),
                StructField("difficulty", StringType(), False),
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
        spark.sql(
            f"ALTER TABLE delta.`{path_quest_infor}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create silver question information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver question information")
        print(str(e).split("JVM stacktrace:")[0])
