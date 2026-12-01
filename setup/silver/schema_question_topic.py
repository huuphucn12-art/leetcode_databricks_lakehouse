from pyspark.sql.types import StructField,StructType,StringType,IntegerType,ArrayType


question_topic_schema = StructType(
    [
        StructField("question_id", IntegerType(), False),
        StructField("topic_tag", ArrayType(StringType()), False),
    ]
)