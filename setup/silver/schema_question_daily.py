from pyspark.sql.types import StructField,StructType,IntegerType,DateType


question_daily_schema = StructType(
    [
        StructField("question_id", IntegerType(), False),
        StructField("date", DateType(), False),
        StructField("_ingested_date", DateType(), True)
    ]
)