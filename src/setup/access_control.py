from databricks.connect import DatabricksSession
from src.config import CATALOG_NAME, USER_EMAIL

spark = DatabricksSession.builder.serverless().getOrCreate()
spark.sql(f"GRANT ALL PRIVILEGES ON CATALOG {CATALOG_NAME} TO `{USER_EMAIL}`")
print("================")
