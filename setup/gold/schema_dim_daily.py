from pyspark.sql.types import StructType,StructField,IntegerType,DateType


dim_daily_schema = StructType(
    [
        StructField("question_id", IntegerType(), True),
        StructField("date", DateType(), True),
    ]
)