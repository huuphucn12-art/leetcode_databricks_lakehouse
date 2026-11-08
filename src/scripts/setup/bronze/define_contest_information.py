from pyspark.sql.types import StructType,StructField,StringType,LongType,ArrayType,MapType
from src.utility.config import BRONZE_DIR

path_bronze_contest = f"{BRONZE_DIR}contest"


def init_bronze_contest_information(spark):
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
        df_contest.write.format("delta").save(path_bronze_contest)
        spark.sql(
            f"ALTER TABLE delta.`{path_bronze_contest}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze contest information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze contest infor")
        print(str(e).split("JVM stacktrace:")[0])
