from pyspark.sql.types import StructType, StructField, StringType, ArrayType,MapType, DateType

question_topic_schema = StructType(
    [
        StructField("questionId", StringType(), True),
        StructField("topicTags", ArrayType(MapType(StringType(), StringType(),True)), True),
        StructField("_ingested_date", DateType(), True)
    ]
)