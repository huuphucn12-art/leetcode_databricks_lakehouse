# Databricks Workflow Jobs

The Databricks Asset Bundle includes two independent jobs, defined in `resources/setup.job.yml` and `resources/pipeline.job.yml`. The selected bundle target determines the catalog: `dev` uses `leetdev`, and `prod` uses `leetprod`.

## Setup Assets

![Setup Assets](setup_job.png)

- **`Setup Assets` (`resources/setup.job.yml`)** initializes the catalog objects and volumes. It then checks the `status` task value. When the value is `RUN_NEXT`, it creates the Bronze, Silver, and Gold schemas in parallel.

## Leetcode Pipeline

![Leetcode Pipeline](workflow_job.png)

- **`Leetcode Pipeline` (`resources/pipeline.job.yml`)** runs the data pipeline in dependency order: `raw_to_bronze` ingests LeetCode data, then `bronze_to_silver` transforms it. After that task succeeds, `silver_to_gold` creates or refreshes the analytics tables while `quarantine_process` records data-quality issues in parallel.
- The job is scheduled daily at 07:00 in the `Asia/Ho_Chi_Minh` time zone. Its schedule is enabled in the Databricks job definition.


## GitHub Actions Deployment Workflow

The [Databricks deployment workflow](../../.github/workflows/deploy_pipeline_databricks.yml) can be started manually or runs daily at 00:00 UTC. It installs the test and Databricks CLI dependencies, runs the connectivity and data checks, validates and deploys the Asset Bundle to the `prod` target, then starts the `pipeline` job.

Configure these GitHub repository secrets for the workflow:

- `DATABRICKS_HOST` and `DATABRICKS_TOKEN` for bundle validation, deployment, and job execution.
- `DATABRICKS_HTTP_PATH` for the Databricks connectivity and data checks.
- `LEETCODE_CSRF_TOKEN` and `LEETCODE_SESSION` for LeetCode data access in those checks.
