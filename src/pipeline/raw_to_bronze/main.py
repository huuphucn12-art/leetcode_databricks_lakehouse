from getdata import load_submission_data
from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
dbutils = w.dbutils

spark = DatabricksSession.builder.serverless().getOrCreate()


# Get submission data
load_submission_data(dbutils, spark)

