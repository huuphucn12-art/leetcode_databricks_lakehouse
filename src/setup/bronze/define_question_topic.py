from pyspark.sql.types import StructType, StructField, StringType, ArrayType
from src.config import BRONZE_DIR

path_quest_topic = f"{BRONZE_DIR}quest_topic"


def init_bronze_question_topic(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_quest_topic)

        # Define schema
        quest_topic_schema = StructType(
            [
                StructField("questionId", StringType(), True),
                StructField("topicTags", ArrayType(StringType()), True),
            ]
        )

        # Create Dataframe
        df_quest_topic = spark.createDataFrame(data=[], schema=quest_topic_schema)

        # Write Dataframe
        df_quest_topic.write.format("delta").save(path_quest_topic)
        print("   --- Create bronze question topic successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze question topic")
        print(e)
