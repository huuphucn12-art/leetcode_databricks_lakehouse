from pyspark.sql.types import StructType,StructField,StringType,LongType,ArrayType,MapType


def init_bronze_contest_information(spark, path_bronze):
    try:
        contest_schema = StructType(
            [
                StructField("title", StringType(), True),
                StructField("titleSlug", StringType(), True),
                StructField("startTime", LongType(), True),
                StructField(
                    "questions",
                    ArrayType(MapType(StringType(), StringType(), True)),
                    True,
                ),
            ]
        )
        df_contest = spark.createDataFrame(data=[], schema=contest_schema)
        df_contest.write.format("delta").save(path_bronze)
        spark.sql(
            f"ALTER TABLE delta.`{path_bronze}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze contest information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze contest infor")
        print(str(e).split("JVM stacktrace:")[0])
