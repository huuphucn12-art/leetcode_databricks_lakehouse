from pyspark.sql.types import (
    DateType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
quarantine_detail_schema = StructType([
    StructField("run_date", DateType(), True),
    StructField("run_timestamp", TimestampType(), True),
    StructField("table_name", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("rule_category", StringType(), True),
    StructField("rule_name", StringType(), True),
    StructField("column_name", StringType(), True),
    StructField("error_message", StringType(), True),
    StructField("raw_payload", StringType(), True),
])