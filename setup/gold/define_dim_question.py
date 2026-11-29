from pyspark.sql.types import StructType, StructField, IntegerType, StringType


def init_gold_dim_question(spark, path_gold, catalog_name, gold_schema):
    try:
        dim_question_schema = StructType(
            [
                StructField("question_id", IntegerType(), True),
                StructField("question_frontend_id", IntegerType(), True),
                StructField("question_title", StringType(), True),
                StructField("question_title_slug", StringType(), True),
                StructField("category_title", StringType(), True),
                StructField("difficulty", StringType(), True)
            ]
        )
        dim_question = spark.createDataFrame(data=[], schema=dim_question_schema)
        dim_question.write.format("delta").save(path_gold)
        spark.sql(
            f"CREATE OR REPLACE VIEW {catalog_name}.{gold_schema}.dim_question AS SELECT * FROM delta.`{path_gold}`"
        )
        print("   --- Create dim question successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create dim question")
        print(str(e).split("JVM stacktrace:")[0])