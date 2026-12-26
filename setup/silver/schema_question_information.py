from pyspark.sql.types import StructField, StructType, StringType, IntegerType,DateType


question_information_schema = StructType(
    [
        StructField("question_id", IntegerType(), False),
        StructField("question_frontend_id", IntegerType(), False),
        StructField("question_title", StringType(), False),
        StructField("question_title_slug", StringType(), False),
        StructField("category_title", StringType(), False),
        StructField("difficulty", StringType(), False),
        StructField("_ingested_date", DateType(), True)
    ]
)