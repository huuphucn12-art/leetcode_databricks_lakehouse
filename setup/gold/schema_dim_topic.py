from pyspark.sql.types import StructType,StructField,IntegerType,StringType,ArrayType


dim_topic_schema = StructType(
    [
        StructField("question_id", IntegerType(), True),
        StructField("topic_tag", ArrayType(StringType()), True),
    ]
)
