import time
import requests
from databricks.sdk.runtime import dbutils, spark

from utility.rtb_runner import RtbRunner
from utility.args import *
from utility.logs import *
from utility.times import is_valid_weekend

from .api_contest_information import process_rtb_contest_information
from .api_question_daily import process_rtb_daily_question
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
    logger = get_logger("load_data")
    session = create_leetcode_session(args.catalog, args.bronze)
    workflow_started = time.perf_counter()

    datasets = (
        ("question_information", process_rtb_question_information, "weekly"),
        ("question_topic", process_rtb_question_topic, "weekly"),
        ("contest", process_rtb_contest_information, "weekly"),
        ("question_daily", process_rtb_daily_question, "daily"),
        ("submission", process_rtb_submission_information, "daily"),
    )
    
    logger.info("Starting Raw_to_bronze Workflow\n")

    for dataset_name, process_raw_to_bronze, frequency in datasets:
        runner = RtbRunner(spark,dbutils, logger,args,dataset_name,frequency,session)
        if frequency == "weekly" and not is_valid_weekend():
            continue
        process_raw_to_bronze(runner)

    logger.info(f"Raw to Bronze workflow finished: datasets={len(datasets)}, duration_seconds={time.perf_counter() - workflow_started:.2f}\n")

if __name__ =="__main__":
    main()