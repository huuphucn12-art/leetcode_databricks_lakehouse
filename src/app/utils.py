import pandas as pd
from databricks import sql

def init_connection():
    connection = sql.connect(
        server_hostname="dbc-5c181c8c-6f39.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/20c23ccf7ea53695",
        access_token="dapi95450accd66110ca6b02c43d403afad2",
        catalog="leetprod",
        schema="gold"
    )
    return connection

def dataframe_time(year_lst):
    start_year=year_lst[0]
    end_year=year_lst[-1]

    time_range= pd.date_range(start=f"{start_year}-01-01", end=f"{end_year}-12-31")
    df_time=pd.DataFrame({
        "activity_year": time_range.year,
        "activity_month": time_range.month
    })
    return df_time