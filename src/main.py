from pipeline.raw_to_bronze import load_submission_data,load_question_daily,load_contest_data,load_question_information_topic
from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient


print("====== Verify Authentication to Databricks ======")
w = WorkspaceClient()
dbutils = w.dbutils

spark = DatabricksSession.builder.serverless().getOrCreate()
print("====== Sucessfull Authentication to Databricks ======")


print("====== Load Submission Data ======")
load_submission_data(spark,dbutils)
print("====== Load Question Information | Topic Data ======")
load_question_information_topic(spark)
print("====== Load Daily Question Data ======")
load_question_daily(spark,dbutils)
print("====== Load Contest Data ======")
load_contest_data(spark,dbutils)
