# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## Init Folder Path

# COMMAND ----------

# Create Catalog Schema Volume
from src.config import CATALOG_NAME,VOLUME_NAME,BRONZE_SCHEMA,SILVER_SCHEMA,GOLD_SCHEMA

spark.sql(f"""DROP CATALOG IF EXISTS `{CATALOG_NAME}` CASCADE""")
spark.sql(f"""CREATE CATALOG `{CATALOG_NAME}`""")
spark.sql(f"""CREATE SCHEMA `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`""")
spark.sql(f"""CREATE SCHEMA `{CATALOG_NAME}`.`{SILVER_SCHEMA}`""")
spark.sql(f"""CREATE SCHEMA `{CATALOG_NAME}`.`{GOLD_SCHEMA}`""")
spark.sql(f"""CREATE VOLUME `{CATALOG_NAME}`.`{BRONZE_SCHEMA}`.`{VOLUME_NAME}`""")
spark.sql(f"""CREATE VOLUME `{CATALOG_NAME}`.`{SILVER_SCHEMA}`.`{VOLUME_NAME}`""")
spark.sql(f"""CREATE VOLUME `{CATALOG_NAME}`.`{GOLD_SCHEMA}`.`{VOLUME_NAME}`""")