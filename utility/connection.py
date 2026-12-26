import streamlit as st
from databricks import sql
from databricks.sdk import WorkspaceClient

def get_connection_for_pipeline(args):
    w = WorkspaceClient()
    warehouses = list(w.warehouses.list())

    db_host = w.config.host
    db_http_path = warehouses[0].odbc_params.path
    db_token = w.config.authenticate()["Authorization"].split(" ")[1]

    connection = sql.connect(
        server_hostname=db_host,
        http_path=db_http_path,
        access_token=db_token,
        catalog=args.catalog,
        schema=args.gold,
    )
    return connection

@st.cache_resource
def get_connection_for_analysis():
    return sql.connect(
        server_hostname=st.secrets["DATABRICKS_HOST"],
        http_path=st.secrets["DATABRICKS_HTTP_PATH"],
        access_token=st.secrets["DATABRICKS_TOKEN"],
        catalog = "leetprod",
        schema = "gold"
    )