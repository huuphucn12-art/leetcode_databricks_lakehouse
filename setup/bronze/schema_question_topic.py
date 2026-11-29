from pyspark.sql.types import StructType, StructField, StringType, ArrayType,MapType

quest_topic_schema = StructType(
    [
        StructField("questionId", StringType(), True),
        StructField("topicTags", ArrayType(MapType(StringType(), StringType(),True)), True),
    ]
)