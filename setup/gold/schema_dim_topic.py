from pyspark.sql.types import StructType,StructField,IntegerType,StringType


dim_topic_schema = StructType(
    [
        StructField("question_id", IntegerType(), True),
        StructField("topic_tag", StringType(), True),
    ]
)
