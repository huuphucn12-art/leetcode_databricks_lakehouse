import time
import requests
from databricks.sdk.runtime import dbutils, spark

from utils import *
from .api_contest_information import process_rtb_contest_information
from .api_question_daily import process_rtb_question_daily
from .api_question_information import process_rtb_question_information
from .api_question_topic import process_rtb_question_topic
from .api_submission_information import process_rtb_submission_information


def create_leetcode_session(catalog_name: str, bronze_schema: str) -> requests.Session:
    leetcode_session = dbutils.secrets.get(
        catalog=catalog_name,
        schema=bronze_schema,
        key="leetcode_session",
    )
    csrf_token = dbutils.secrets.get(
        catalog=catalog_name,
        schema=bronze_schema,
        key="leetcode_csrf_token",
    )

    header = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    }
    session = requests.session()
    session.headers.update(header)
    session.cookies.set("LEETCODE_SESSION", leetcode_session, domain="leetcode.com")
    session.cookies.set("csrftoken", csrf_token, domain="leetcode.com")
    return session


def main():
    args = parse_args()
    session = create_leetcode_session(args.catalog, args.bronze)
    logger = get_logger("load_data")
    landing = get_landing(args.catalog, args.bronze, args.volume)
    workflow_started = time.perf_counter()

    bronze_paths = {
        "question_information": str(landing /"quest_infor"),
        "question_topic": str(landing / "quest_topic"),
        "contest":  str(landing / "contest"),
        "daily_question": str(landing / "quest_daily"),
        "submission": str(landing / "submission"),
    }

    datasets = (
        ("question_information", process_rtb_question_information),
        ("question_topic", process_rtb_question_topic),
        ("contest", process_rtb_contest_information),
        ("daily_question", process_rtb_question_daily),
        ("submission", process_rtb_submission_information),
    )
    
    logger.info("Starting Raw_to_bronze Workflow\n")

    for dataset_name, process_dataset in datasets:
        path = bronze_paths[dataset_name]
        process_dataset(spark, dbutils,logger, dataset_name, session, path)

    logger.info(f"Raw-to-bronze workflow finished: datasets={len(datasets)}, duration_seconds={time.perf_counter() - workflow_started:.2f}\n")

if __name__ =="__main__":
    main()