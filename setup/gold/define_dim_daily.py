from pyspark.sql.types import StructType,StructField,IntegerType,DateType


def init_gold_dim_daily(spark, path_gold, catalog_name, gold_schema):
    try:
        dim_daily_schema = StructType(
            [
                StructField("question_id", IntegerType(), True),
                StructField("date", DateType(), True),
            ]
        )
        dim_daily = spark.createDataFrame(data=[], schema=dim_daily_schema)
        dim_daily.write.format("delta").mode("overwrite").save(path_gold)
        spark.sql(
            f"CREATE OR REPLACE VIEW {catalog_name}.{gold_schema}.dim_daily AS SELECT * FROM delta.`{path_gold}`"
        )
        print("   --- Create dim daily successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create dim daily")
        print(str(e).split("JVM stacktrace:")[0])
