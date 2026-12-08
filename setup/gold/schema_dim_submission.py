from pyspark.sql.types import StructType,StructField,LongType,IntegerType,DateType,StringType,DoubleType


dim_submission_schema = StructType(
    [
        StructField("sub_id", LongType(), True),
        StructField("question_id", IntegerType(), True),
        StructField("sub_date", DateType(), True),
        StructField("timestamp", StringType(), True),
        StructField("status_display", StringType(), True),
        StructField("language", StringType(), True),
        StructField("runtime_ms", IntegerType(), True),
        StructField("memory_mb", DoubleType(), True),
    ]
)
