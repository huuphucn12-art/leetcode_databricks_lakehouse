from src.config import SILVER_DIR
from pyspark.sql.types import StructField, StructType, StringType, LongType

path_sub_code = f"{SILVER_DIR}sub_code"


def init_silver_sub_code(spark,dbutils):
    try:
        # Create Folder
        dbutils.fs.mkdirs(path_sub_code)

        # Define schema
        sub_code_schema = StructType(
            [
                StructField("sub_id", LongType(), False),
                StructField("language", StringType(), False),
                StructField("runtime", StringType(), False),
                StructField("memory", StringType(), False),
                StructField("code", StringType(), False),
            ]
        )

        # Create Dataframe
        df_silver_sub_code = spark.createDataFrame(data=[], schema=sub_code_schema)

        # Write Dataframe
        df_silver_sub_code.write.format("delta").mode("overwrite").save(path_sub_code)

        # Set CDF
        spark.sql(
            f"ALTER TABLE delta.`{path_sub_code}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create silver sub code successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create silver sub code")
        print(e)
