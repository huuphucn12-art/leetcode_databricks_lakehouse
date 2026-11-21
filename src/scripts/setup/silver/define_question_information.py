from pyspark.sql.types import StructField, StructType, StringType, IntegerType


def init_silver_question_information(spark, path_silver):
    try:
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
        df_silver_quest_infor = spark.createDataFrame(
            data=[], schema=quest_infor_schema
        )
        df_silver_quest_infor.write.format("delta").mode("overwrite").save(
            path_silver
        )
        spark.sql(
            f"ALTER TABLE delta.`{path_silver}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create silver question information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver question information")
        print(str(e).split("JVM stacktrace:")[0])
