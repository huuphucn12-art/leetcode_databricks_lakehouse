import os
from dotenv import load_dotenv,find_dotenv
from databricks import sql
from databricks.sdk.core import Config, oauth_service_principal
from src.config import CATALOG_NAME,GOLD_SCHEMA

load_dotenv(find_dotenv(), override=True)
server_hostname = os.getenv("DATABRICKS_HOST")

def credential_provider():
  config = Config(
    host          = f"https://{server_hostname}",
    client_id     = os.getenv("DATABRICKS_CLIENT_ID"),
    client_secret = os.getenv("DATABRICKS_CLIENT_SECRET"))
  return oauth_service_principal(config)

connection = sql.connect(
  server_hostname=os.getenv("DATABRICKS_HOST"),
  http_path= os.getenv("DATABRICKS_HTTP_PATH"),
  credentials_provider = credential_provider,
  catalog = CATALOG_NAME,
  schema = GOLD_SCHEMA,
)