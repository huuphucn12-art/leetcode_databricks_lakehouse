from pyspark.sql.types import StructField,StructType,IntegerType,DateType,LongType


question_daily_schema = StructType(
    [
        StructField("question_id", IntegerType(), False),
        StructField("date", DateType(), False),
        StructField("year", LongType(), False),
    ]
)