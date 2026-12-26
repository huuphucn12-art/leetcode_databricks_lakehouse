from pyspark.sql.types import StructType,StructField,StringType,ArrayType,MapType, DateType


contest_schema = StructType(
    [
        StructField("title", StringType(), True),
        StructField("titleSlug", StringType(), True),
        StructField("startTime", StringType(), True),
        StructField(
            "questions",
            ArrayType(MapType(StringType(), StringType(), True)),
            True,
        ),
        StructField("_ingested_date", DateType(), True)
    ]
)