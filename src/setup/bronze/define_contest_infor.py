from pyspark.sql.types import StructType, StructField, StringType, LongType
from src.config import BRONZE_DIR

path_contest_infor = f"{BRONZE_DIR}contest_infor"


def init_bronze_contest_infor(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_contest_infor)

        # Define schema
        contest_infor_schema = StructType(
            [
                StructField("startTime", LongType(), True),
                StructField("title", StringType(), True),
                StructField("titleSlug", StringType(), True),
            ]
        )

        # Create Dataframe
        df_contest_infor = spark.createDataFrame(data=[], schema=contest_infor_schema)

        # Write Dataframe
        df_contest_infor.write.format("delta").save(path_contest_infor)

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_contest_infor}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze contest infor successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze contest infor")
        print(e)
