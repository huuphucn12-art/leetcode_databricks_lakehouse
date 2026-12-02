from pyspark.sql.types import StructType, StructField, IntegerType, StringType


dim_question_schema = StructType(
    [
        StructField("question_id", IntegerType(), True),
        StructField("question_frontend_id", IntegerType(), True),
        StructField("question_title", StringType(), True),
        StructField("question_title_slug", StringType(), True),
        StructField("category_title", StringType(), True),
        StructField("difficulty", StringType(), True)
    ]
)
