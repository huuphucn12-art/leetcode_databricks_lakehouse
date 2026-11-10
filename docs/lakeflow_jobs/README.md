# Databricks Workflow Jobs
The Databricks Asset Bundle defines three jobs across `src/notebook/main.job.yml`, `resources/setup.job.yml`, and `resources/workflow.job.yml`:

## Leetcode Pipeline
![Leetcode Pipeline](main_job.png)


- **`Leetcode Pipeline` (`main.job.yml`)** is the parent job and entry point. It runs the `Setup Assets` job first, then starts `Workflow Data` only after setup completes successfully. The parent job also declares a `catalog` parameter and sends success and failure notifications to the current workspace user.

## Setup Assets
![Setup Assets](setup_job.png)

- **`Setup Assets` (`setup.job.yml`)** prepares the data environment. It runs `define_catalog_schema_volume` first, then checks the notebook's `status` task value. When that value is `RUN_NEXT`, it creates the Bronze schema, followed by the Silver and Gold schemas in sequence. This makes the schemas available before data processing starts.

## Workflow Data
![Workflow Data](workflow_job.png)

- **`Workflow Data` (`workflow.job.yml`)** runs the medallion pipeline in dependency order: `raw_to_bronze` ingests LeetCode data, `bronze_to_silver` cleans and transforms it, and `silver_to_gold` produces analytics tables. LeetCode session credentials are passed to the ingestion notebook; Databricks connection settings are passed to the Gold notebook.

The job definitions are included by `databricks.yml` and deployed as a Databricks Asset Bundle. The `dev` target uses the `leetdev` catalog, while `prod` uses `leetprod`. The GitHub Actions workflow `deploy_pipeline_databricks.yml` validates and deploys the production bundle, then runs `Leetcode_Pipeline`; it can be started manually or runs on its daily schedule. Configure the referenced LeetCode and Databricks credentials as GitHub repository secrets so the workflow can provide them to the bundle.

