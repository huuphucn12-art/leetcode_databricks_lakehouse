from pyspark.sql.types import StructType, StructField, StringType, ArrayType,MapType


def init_bronze_question_topic(spark, path_bronze):
    try:
        quest_topic_schema = StructType(
            [
                StructField("questionId", StringType(), True),
                StructField("topicTags", ArrayType(MapType(StringType(), StringType(),True)), True),
            ]
        )
        df_quest_topic = spark.createDataFrame(data=[], schema=quest_topic_schema)
        df_quest_topic.write.mode("overwrite").format("delta").save(path_bronze)
        print("   --- Create bronze question topic successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze question topic")
        print(str(e).split("JVM stacktrace:")[0])