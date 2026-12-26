from databricks.sdk.runtime import spark

from utility.args import parse_args
from utility.logs import get_logger,get_path
from utility.connection import get_connection_for_pipeline

from .view_dim_contest import process_view_contest_information
from .view_dim_daily import process_view_question_daily
from .view_dim_question import process_view_question_information
from .view_dim_topic import process_view_question_topic
from .view_dim_submission import process_view_submission_information
from .schema_quarantine_details import quarantine_detail_schema
from .schema_quarantine_summary import quarantine_summary_schema


def init_quarantine_in_gold_layer(
    logger, dataset_name, dataset_schema, catalog, gold, path
) -> None:
    try:
        df = spark.createDataFrame(data=[], schema=dataset_schema)
        df.write.format("delta").mode("append").option(
            "delta.enableRowTracking", "true"
        ).save(path)
        spark.sql(
            f"CREATE OR REPLACE VIEW {catalog}.{gold}.{dataset_name} AS SELECT * FROM delta.`{path}`"
        )
        spark.sql(f"ALTER TABLE delta.`{path}` CLUSTER BY AUTO;")
        logger.info(f"Successfully create {dataset_name} dataset\n")
    except Exception as e:
        raise Exception(f"Failed to create gold dataset {dataset_name} at {path}\n{e}")


def main() -> None:
    args = parse_args()
    logger = get_logger("init_gold")
    connection = get_connection_for_pipeline(args)

    storage_path = get_path(args.catalog, args.silver, args.storage)
    quarantine_path = get_path(args.catalog, args.gold, args.quarantine)

    dim_datasets = [
        ("contest", process_view_contest_information),
        ("question_daily", process_view_question_daily),
        ("question_topic", process_view_question_topic),
        ("question_information", process_view_question_information),
        ("submission", process_view_submission_information),
    ]

    quarantine_datasets = [
        ("quarantine_summary", quarantine_summary_schema),
        ("quarantine_detail", quarantine_detail_schema),
    ]

    logger.info(
        f"Starting gold initialization: catalog={args.catalog}, schema={args.gold}\n"
    )
    for dataset_name, dataset_schema in quarantine_datasets:
        quarantine_data_path = f"{quarantine_path}/{dataset_name}"
        init_quarantine_in_gold_layer(
            logger,
            dataset_name,
            dataset_schema,
            args.catalog,
            args.gold,
            quarantine_data_path,
        )
    for dataset_name, process_view_dataset in dim_datasets:
        storage_data_path = f"{storage_path}/{dataset_name}"
        process_view_dataset(connection, storage_data_path, logger)

    logger.info(f"Gold initialization completed\n")
