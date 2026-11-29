from pyspark.sql.types import StructField,StructType,StringType,IntegerType,ArrayType


def init_silver_question_topic(spark, path_silver):
    try:
        quest_topic_schema = StructType(
            [
                StructField("question_id", IntegerType(), False),
                StructField("topic_tag", ArrayType(StringType()), False),
            ]
        )
        df_silver_quest_topic = spark.createDataFrame(
            data=[], schema=quest_topic_schema
        )
        df_silver_quest_topic.write.mode("overwrite").format("delta").save(path_silver)
        print("   --- Create silver question topic successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver question topic")
        print(str(e).split("JVM stacktrace:")[0])