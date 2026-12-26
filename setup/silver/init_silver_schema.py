from databricks.sdk.runtime import spark, dbutils

from utility.args import parse_args
from utility.logs import get_logger, get_path

from .schema_contest import contest_schema
from .schema_question_daily import question_daily_schema
from .schema_question_information import question_information_schema
from .schema_question_topic import question_topic_schema
from .schema_submission import submission_schema


def init_dataframe_in_silver_layer(
    logger, dataset_name, dataset_schema, storage_data_path, quarantine_data_path
) -> None:
    try:
        df = spark.createDataFrame(data=[], schema=dataset_schema)
        df.write.format("delta").mode("append").option("mergeSchema", "true").save(
            storage_data_path
        )
        spark.sql(
            f"ALTER TABLE delta.`{storage_data_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        spark.sql(f"ALTER TABLE delta.`{storage_data_path}` CLUSTER BY AUTO;")
        dbutils.fs.mkdirs(quarantine_data_path)

        logger.info(f"Created bronze dataset {dataset_name} successfully\n")
    except Exception as e:
        raise Exception(
            f"Failed to create silver dataset {dataset_name} at {storage_data_path}\n{e}"
        )


def main() -> None:
    args = parse_args()
    logger = get_logger("init_silver")
    storage_path = get_path(args.catalog, args.silver, args.storage)
    quarantine_path = get_path(args.catalog, args.silver, args.quarantine)

    datasets = [
        ("question_information", question_information_schema),
        ("question_topic", question_topic_schema),
        ("contest", contest_schema),
        ("question_daily", question_daily_schema),
        ("submission", submission_schema),
    ]

    logger.info(
        f"Starting silver initialization: catalog={args.catalog}, schema={args.silver}\n"
    )

    for dataset_name, dataset_schema in datasets:
        storage_data_path = f"{storage_path}/{dataset_name}"
        quarantine_data_path = f"{quarantine_path}/{dataset_name}"
        init_dataframe_in_silver_layer(
            logger,
            dataset_name,
            dataset_schema,
            storage_data_path,
            quarantine_data_path,
        )

    logger.info(f"Silver initialization completed")
