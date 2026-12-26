from pyspark.sql.types import StructField,StructType,StringType,IntegerType,LongType,DateType,DoubleType


submission_schema = StructType(
    [
        StructField("sub_id", LongType(), False),
        StructField("question_id", IntegerType(), False),
        StructField("sub_date", DateType(), False),
        StructField("language", StringType(), False),
        StructField("timestamp", StringType(), True),
        StructField("status_display", StringType(), False),
        StructField("runtime_ms", IntegerType(), False),
        StructField("memory_mb", DoubleType(), False),
        StructField("_ingested_date", DateType(), True)
    ]
)
