import requests
import os
from databricks.connect import DatabricksSession
from databricks.sdk.core import Config

# 3. Khởi tạo Spark Session trỏ thẳng tới hạ tầng Serverless
spark = DatabricksSession.builder.serverless().getOrCreate()
