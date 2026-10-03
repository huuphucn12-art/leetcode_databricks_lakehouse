from pyspark.sql.types import StructType, StructField, StringType, LongType
from src.config import BRONZE_DIR

path_quest_daily = f"{BRONZE_DIR}quest_daily"


def init_bronze_question_daily(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_quest_daily)

        # Define schema
        quest_daily_schema = StructType(
            [
                StructField("date", StringType(), True),
                StructField("year", LongType(), True),
                StructField("questionId", StringType(), True),
                StructField("title", StringType(), True),
            ]
        )

        # Create Dataframe
        df_quest_daily = spark.createDataFrame(data=[], schema=quest_daily_schema)

        # Write Dataframe
        df_quest_daily.write.format("delta").save(path_quest_daily)

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_quest_daily}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze question daily successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze question daily")
        print(e)
