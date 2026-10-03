from src.config import SILVER_DIR
from pyspark.sql.types import StructField, StructType, StringType, DateType

path_contest_infor = f"{SILVER_DIR}contest_infor"


def init_silver_contest_infor(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_contest_infor)

        # Define schema
        contest_infor_schema = StructType(
            [
                StructField("contest_id", StringType(), False),
                StructField("contest_title", StringType(), False),
                StructField("date", DateType(), False),
                StructField("start_time", StringType(), False),
            ]
        )

        # Create Dataframe
        df_silver_contest_infor = spark.createDataFrame(
            data=[], schema=contest_infor_schema
        )

        # Write Dataframe
        df_silver_contest_infor.write.format("delta").mode("overwrite").save(
            path_contest_infor
        )

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_contest_infor}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create silver contest infor successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver contest infor")
        print(e)
