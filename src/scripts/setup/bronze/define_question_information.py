from pyspark.sql.types import StructType, StructField, StringType


def init_bronze_question_information(spark, path_bronze):
    try:
        quest_infor_schema = StructType(
            [
                StructField("categoryTitle", StringType(), True),
                StructField("difficulty", StringType(), True),
                StructField("questionFrontendId", StringType(), True),
                StructField("questionId", StringType(), True),
                StructField("title", StringType(), True),
                StructField("titleSlug", StringType(), True),
            ]
        )
        df_quest_infor = spark.createDataFrame(data=[], schema=quest_infor_schema)
        df_quest_infor.write.format("delta").option("mergeSchema", "true").save(
            path_bronze
        )
        spark.sql(
            f"ALTER TABLE delta.`{path_bronze}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze question information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze question information")
        print(str(e).split("JVM stacktrace:")[0])