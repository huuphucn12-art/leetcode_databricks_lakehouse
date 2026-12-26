from pyspark.sql.types import StructType, StructField, StringType, DateType

question_information_schema = StructType(
    [
        StructField("categoryTitle", StringType(), True),
        StructField("difficulty", StringType(), True),
        StructField("questionFrontendId", StringType(), True),
        StructField("questionId", StringType(), True),
        StructField("title", StringType(), True),
        StructField("titleSlug", StringType(), True),
        StructField("_ingested_date", DateType(), True)
    ]
)