import pandas as pd

from databricks import sql
from config import SERVER_HOSTNAME,HTTP_PATH,ACCESS_TOKEN
def init_connection():
    connection = sql.connect(
        server_hostname=SERVER_HOSTNAME,
        http_path=HTTP_PATH,
        access_token=ACCESS_TOKEN,
        catalog="leetdev",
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