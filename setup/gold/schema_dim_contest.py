from pyspark.sql.types import StructType, StructField, StringType,IntegerType, LongType


dim_contest_schema = StructType(
    [
        StructField("contest_id", LongType(), True),      
        StructField("contest_title_slug", StringType(), True),
        StructField("contest_title", StringType(), True),
        StructField("start_time", StringType(), True),
        StructField("question_id", IntegerType(), True),
        StructField("credit", IntegerType(), True),
    ]
)