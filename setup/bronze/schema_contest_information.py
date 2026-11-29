from pyspark.sql.types import StructType,StructField,StringType,ArrayType,MapType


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
    ]
)