from src.utility.config import SILVER_DIR
from pyspark.sql.types import StructField,StructType,StringType,DateType,ArrayType,MapType,IntegerType

path_silver_contest_infor = f"{SILVER_DIR}contest"


def init_silver_contest_information(spark):
    try:
        contest_infor_schema = StructType(
            [
                StructField("contest_id", StringType(), False),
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
        df_silver_contest_infor = spark.createDataFrame(
            data=[], schema=contest_infor_schema
        )
        df_silver_contest_infor.write.format("delta").mode("overwrite").save(
            path_silver_contest_infor
        )
        spark.sql(
            f"ALTER TABLE delta.`{path_silver_contest_infor}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create silver contest information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver contest information")
        print(str(e).split("JVM stacktrace:")[0])
