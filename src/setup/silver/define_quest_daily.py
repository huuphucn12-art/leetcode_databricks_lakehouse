from src.config import SILVER_DIR
from pyspark.sql.types import (
    StructField,
    StructType,
    StringType,
    IntegerType,
    DateType,
    LongType,
)

path_quest_daily = f"{SILVER_DIR}quest_daily"


def init_silver_quest_daily(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_quest_daily)

        # Define schema
        quest_daily_schema = StructType(
            [
                StructField("question_id", IntegerType(), False),
                StructField("question_title", StringType(), False),
                StructField("date", DateType(), False),
                StructField("year", LongType(), False),
            ]
        )

        # Create Dataframe
        df_silver_quest_daily = spark.createDataFrame(
            data=[], schema=quest_daily_schema
        )

        # Write Dataframe
        df_silver_quest_daily.write.format("delta").partitionBy("year").mode(
            "overwrite"
        ).save(path_quest_daily)

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_quest_daily}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create silver quest daily successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver quest daily")
        print(e)
