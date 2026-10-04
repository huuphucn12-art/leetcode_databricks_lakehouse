from src.config import SILVER_DIR
from pyspark.sql.types import (
    StructField,
    StructType,
    StringType,
    IntegerType,
    ArrayType,
)

path_quest_topic = f"{SILVER_DIR}quest_topic"


def init_silver_question_topic(spark):
    try:
        # Define schema
        quest_topic_schema = StructType(
            [
                StructField("question_id", IntegerType(), False),
                StructField("topic_tag", ArrayType(StringType()), False),
            ]
        )

        # Create Dataframe
        df_silver_quest_topic = spark.createDataFrame(
            data=[], schema=quest_topic_schema
        )

        # Write Dataframe
        df_silver_quest_topic.write.format("delta").mode("overwrite").save(
            path_quest_topic
        )
        print("   --- Create silver question topic successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver question topic")
        print(str(e).split("JVM stacktrace:")[0])
