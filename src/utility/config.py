from databricks.sdk.runtime import dbutils

dbutils.widgets.text("catalog","")
CATALOG_NAME = dbutils.widgets.get("catalog")

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

VOLUME_NAME = "storage"

BRONZE_DIR = f"/Volumes/{CATALOG_NAME}/{BRONZE_SCHEMA}/{VOLUME_NAME}/"
SILVER_DIR = f"/Volumes/{CATALOG_NAME}/{SILVER_SCHEMA}/{VOLUME_NAME}/"
GOLD_DIR = f"/Volumes/{CATALOG_NAME}/{GOLD_SCHEMA}/{VOLUME_NAME}/"