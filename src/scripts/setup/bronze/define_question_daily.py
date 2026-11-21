from pyspark.sql.types import StructType, StructField, StringType, LongType


def init_bronze_question_daily(spark, path_bronze):
    try:
        quest_daily_schema = StructType(
            [
                StructField("date", StringType(), True),
                StructField("year", LongType(), True),
                StructField("questionId", StringType(), True),
            ]
        )
        df_quest_daily = spark.createDataFrame(data=[], schema=quest_daily_schema)
        df_quest_daily.write.format("delta").save(path_bronze)
        spark.sql(
            f"ALTER TABLE delta.`{path_bronze}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create Bronze Question Daily successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create Bronze Question Daily")
        print(str(e).split("JVM stacktrace:")[0])
