import os
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv())

CATALOG_NAME = "leetdev"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

VOLUME_NAME = "storage"

BRONZE_DIR = f"/Volumes/{CATALOG_NAME}/{BRONZE_SCHEMA}/{VOLUME_NAME}/"
SILVER_DIR = f"/Volumes/{CATALOG_NAME}/{SILVER_SCHEMA}/{VOLUME_NAME}/"
GOLD_DIR = f"/Volumes/{CATALOG_NAME}/{GOLD_SCHEMA}/{VOLUME_NAME}/"

SERVER_HOSTNAME = os.getenv("DTB_COMPUTE_SERVER_HOSTNAME")
HTTP_PATH = os.getenv("DTB_COMPUTE_HTTP_PATH")
ACCESS_TOKEN = os.getenv("DTB_STREAMLIT_ACCESS_TOKEN")
CSRFTOKEN = os.getenv("CSRFTOKEN")
LEETCODE_SESSION = os.getenv("LEETCODE_SESSION")
