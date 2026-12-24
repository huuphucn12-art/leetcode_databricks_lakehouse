from pyspark.sql.types import (
    DateType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

quarantine_summary_schema = StructType(
    [
        StructField("run_date", DateType(), True),
        StructField("run_timestamp", TimestampType(), True),
        StructField("table_name", StringType(), True),
        StructField("total_ingested", LongType(), True),
        StructField("valid_records", LongType(), True),
        StructField("error_records", LongType(), True),
        StructField("warn_records", LongType(), True),
    ]
)
