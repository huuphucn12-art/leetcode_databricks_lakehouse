"""
    Note: 
        This file will be used for adjust specific schema in bronze layer
        Do not intergrate into pipeline configuration
    Usage:
        Step 1: Define your catalog, schema, volume, table_name you want to modify
        Step 2: Define transformation logic
"""
from pathlib import Path
from databricks.connect import DatabricksSession
from databricks.sdk.runtime import spark
from utils import *
from pyspark.sql.functions import col
spark = DatabricksSession.builder.serverless().getOrCreate()

# Step 1
catalog = "leetdev"
schema = "bronze"
volume = "storage"
name = "quest_infor"


def main():
    landing = get_landing(catalog,schema,volume)
    path = str(landing / name)
    df = spark.read.format("delta").load(path)

    # Step 2
    df_updated = df

    df_updated.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(path)

if __name__ =="__main__":
    main()