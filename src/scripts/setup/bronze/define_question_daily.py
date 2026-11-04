from pyspark.sql.types import StructType, StructField, StringType, LongType
from src.utility.config import BRONZE_DIR

path_quest_daily = f"{BRONZE_DIR}quest_daily"


def init_bronze_question_daily(spark):
    try:
        # Define schema
        quest_daily_schema = StructType(
            [
                StructField("date", StringType(), True),
                StructField("year", LongType(), True),
                StructField("questionId", StringType(), True),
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
        print("   --- Create Bronze Question Daily successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create Bronze Question Daily")
        print(str(e).split("JVM stacktrace:")[0])
