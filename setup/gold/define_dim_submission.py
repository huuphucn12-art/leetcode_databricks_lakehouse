from pyspark.sql.types import StructType,StructField,LongType,IntegerType,DateType,StringType,DoubleType


def init_gold_dim_submission(spark, path_gold, catalog_name, gold_schema):
    try:
        dim_submission_schema = StructType(
            [
                StructField("sub_id", LongType(), True),
                StructField("question_id", IntegerType(), True),
                StructField("sub_date", DateType(), True),
                StructField("timestamp", StringType(), True),
                StructField("status_display", StringType(), True),
                StructField("language", StringType(), True),
                StructField("runtime_ms", IntegerType(), True),
                StructField("memory_mb", DoubleType(), True),
            ]
        )
        dim_submission = spark.createDataFrame(data=[], schema=dim_submission_schema)
        dim_submission.write.format("delta").save(path_gold)
        spark.sql(
            f"CREATE OR REPLACE VIEW {catalog_name}.{gold_schema}.dim_submission AS SELECT * FROM delta.`{path_gold}`"
        )
        print("   --- Create dim submission successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create dim submission")
        print(str(e).split("JVM stacktrace:")[0])

