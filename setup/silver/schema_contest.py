from pyspark.sql.types import StructField,StructType,StringType,DateType,ArrayType,MapType,IntegerType


contest_schema = StructType(
    [
        StructField("contest_title_slug", StringType(), False),
        StructField("contest_title", StringType(), False),
        StructField("date", DateType(), False),
        StructField("start_time", StringType(), False),
        StructField(
            "questions",
            ArrayType(MapType(StringType(), IntegerType(), True)),
            True,
        ),
    ]
)