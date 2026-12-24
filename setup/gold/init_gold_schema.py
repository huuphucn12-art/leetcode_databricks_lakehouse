import sys
from databricks.sdk.runtime import spark
from pathlib import Path

from utility.args import *
from utility.logs import *

from .schema_dim_contest import dim_contest_schema
from .schema_dim_daily import dim_daily_schema
from .schema_dim_question import dim_question_schema
from .schema_dim_topic import dim_topic_schema
from .schema_dim_submission import dim_submission_schema
from .schema_quarantine_details import quarantine_detail_schema
from .schema_quarantine_summary import quarantine_summary_schema

def get_dir(catalog: str, schema: str, volume: str) -> str:
    return Path(f"/Volumes/{catalog}/{schema}/{volume}")


def init_storage_in_gold_layer(
    spark, logger, dataset_name, dataframe_schema, catalog, gold_schema, path
) -> None:
    try:
        logger.info(f"Creating gold dataset {dataset_name}")

        df = spark.createDataFrame(data=[], schema=dataframe_schema)
        df.write.format("delta").mode("append").option("delta.enableRowTracking", "true").save(path)
        spark.sql(
            f"CREATE OR REPLACE VIEW {catalog}.{gold_schema}.{dataset_name} AS SELECT * FROM delta.`{path}`"
        )
        spark.sql(
            f"ALTER TABLE delta.`{path}` CLUSTER BY AUTO;"
        )
        logger.info(f"Created gold dataset {dataset_name} successfully\n")
    except Exception as e:
        logger.error(f"Failed to create gold dataset {dataset_name} at {path}")
        logger.error(e)
        sys.exit()
 

def main() -> None:
    args = parse_args()
    logger = get_logger(__name__)
    catalog, gold_schema = args.catalog, args.gold
    storage_path = get_dir(args.catalog, args.gold, args.storage)
    quarantine_path = get_dir(args.catalog, args.gold, args.quarantine)

    storage_datasets = (
        ("dim_question", dim_question_schema),
        ("dim_topic", dim_topic_schema),
        ("dim_contest", dim_contest_schema),
        ("dim_daily", dim_daily_schema),
        ("dim_submission", dim_submission_schema),
    )

    quarantine_datasets = (
        ("quarantine_summary", quarantine_summary_schema),
        ("quarantine_detail", quarantine_detail_schema)
    )

    logger.info(
        f"Starting gold initialization: catalog={args.catalog}, schema={args.gold}\n"
    )
    for dataset_name, dataframe_schema in storage_datasets:
        storage_data_path = (storage_path / dataset_name).as_posix()
        init_storage_in_gold_layer(
            spark, logger, dataset_name, dataframe_schema, catalog, gold_schema, storage_data_path 
        )

    for dataset_name, dataframe_schema in quarantine_datasets:
        quarantine_data_path = (quarantine_path / dataset_name).as_posix()
        init_storage_in_gold_layer(
            spark, logger, dataset_name, dataframe_schema, catalog, gold_schema, quarantine_data_path 
        )

    logger.info(f"gold initialization completed: datasets={len(storage_datasets)+ len(quarantine_datasets)}")


if __name__ == "__main__":
    main()
