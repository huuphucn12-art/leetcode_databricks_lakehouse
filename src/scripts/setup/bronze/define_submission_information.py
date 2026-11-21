from pyspark.sql.types import StructType, StructField, StringType


def init_bronze_submission_information(spark, path_bronze):
    try:
        submission_schema = StructType(
            [
                StructField("id", StringType(), True),
                StructField("titleSlug", StringType(), True),
                StructField("timestamp", StringType(), True),
                StructField("statusDisplay", StringType(), True),
                StructField("lang", StringType(), True),
                StructField("runtime", StringType(), True),
                StructField("memory", StringType(), True),
            ]
        )
        df_submission = spark.createDataFrame(data=[], schema=submission_schema)
        df_submission.write.format("delta").save(path_bronze)
        spark.sql(
            f"ALTER TABLE delta.`{path_bronze}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze submission information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze submission information")
        print(str(e).split("JVM stacktrace:")[0])
