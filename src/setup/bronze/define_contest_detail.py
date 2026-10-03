from pyspark.sql.types import StructType, StructField, StringType, ArrayType, MapType
from src.config import BRONZE_DIR

path_contest_detail = f"{BRONZE_DIR}contest_detail"


def init_bronze_contest_detail(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_contest_detail)

        # Define schema
        contest_detail_schema = StructType(
            [
                StructField(
                    "questions",
                    ArrayType(MapType(StringType(), StringType(), True)),
                    True,
                ),
                StructField("titleSlug", StringType(), True),
            ]
        )

        # Create Dataframe
        df_contest_detail = spark.createDataFrame(data=[], schema=contest_detail_schema)

        # Write Dataframe
        df_contest_detail.write.format("delta").save(path_contest_detail)

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_contest_detail}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze contest detail successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze contest detail")
        print(e)
