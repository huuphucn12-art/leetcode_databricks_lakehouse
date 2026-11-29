from pyspark.sql.types import StructType,StructField,IntegerType,StringType,ArrayType


def init_gold_dim_topic(spark, path_gold, catalog_name, gold_schema):
    try:
        dim_topic_schema = StructType(
            [
                StructField("question_id", IntegerType(), True),
                StructField("topic_tag", ArrayType(StringType()), True),
            ]
        )
        dim_topic = spark.createDataFrame(data=[], schema=dim_topic_schema)
        dim_topic.write.format("delta").mode("overwrite").save(path_gold)
        spark.sql(
            f"CREATE OR REPLACE VIEW {catalog_name}.{gold_schema}.dim_topic AS SELECT * FROM delta.`{path_gold}`"
        )
        print("   --- Create dim topic successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create dim topic")
        print(str(e).split("JVM stacktrace:")[0])