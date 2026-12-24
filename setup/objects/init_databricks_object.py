from databricks.connect import DatabricksSession
from databricks.sdk.runtime import dbutils,spark
from utility.logs import get_logger
from utility.args import parse_args

def main():
    logger = get_logger("init_objects")
    args = parse_args()

    try:
        spark.sql(f"USE CATALOG {args.catalog}")
        logger.info(f"Catalog {args.catalog} is available")
        dbutils.jobs.taskValues.set(key="status", value="STOP")
    except:
        logger.info(f"Catalog {args.catalog} is not available\n")
        print(f"   --- Process init unity catalog objects ---\n")

        spark.sql(f"""CREATE CATALOG IF NOT EXISTS `{args.catalog}`""")
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{args.catalog}`.`{args.bronze}`""")
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{args.catalog}`.`{args.silver}`""")
        spark.sql(f"""CREATE SCHEMA IF NOT EXISTS `{args.catalog}`.`{args.gold}`""")
        spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{args.catalog}`.`{args.bronze}`.`{args.storage}`""")
        spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{args.catalog}`.`{args.silver}`.`{args.storage}`""")
        spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{args.catalog}`.`{args.silver}`.`{args.quarantine}`""")
        spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{args.catalog}`.`{args.gold}`.`{args.storage}`""")
        spark.sql(f"""CREATE VOLUME IF NOT EXISTS `{args.catalog}`.`{args.gold}`.`{args.quarantine}`""")

        logger.info("Successfully create databricks object\n")
        dbutils.jobs.taskValues.set(key="status", value="RUN_NEXT")