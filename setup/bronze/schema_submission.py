from pyspark.sql.types import StructType, StructField, StringType

submission_schema = StructType(
    [
        StructField("id", StringType(), True),
        StructField("titleSlug", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("statusDisplay", StringType(), True),
        StructField("lang", StringType(), True),
        StructField("runtime", StringType(), True),
        StructField("memory", StringType(), True),
    ]
)