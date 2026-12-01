from pyspark.sql.types import StructType, StructField, StringType, MapType

question_daily_schema = StructType([
    StructField("date", StringType(), True),
    StructField("question", MapType(StringType(), StringType(), True), True),
])
