from pyspark.sql.types import StructField,StructType,StringType,IntegerType, DateType


question_topic_schema = StructType(
    [
        StructField("question_id", IntegerType(), True),
        StructField("topic_tag", StringType(), True),
        StructField("_ingested_date", DateType(), True)
    ]
)