# 🚀 LeetCode Analytics Lakehouse

LeetCode Analytics Lakehouse is a data engineering and analytics project that collects LeetCode problem, topic, daily challenge, contest, and submission data. It processes the data in Databricks, tracks data quality via a monitoring dashboard, and presents personal practice and performance insights in a Streamlit dashboard.

> 🌐 **Live Production Web Application**: 
>
> - **🚀 Leetcode Analytics Dashboard: [https://leetcode-analytics-dashboard.streamlit.app/](https://leetcode-analytics-dashboard.streamlit.app/)**
>
> - **🛡️ Data Quality Monitoring Dashboard: [https://leetcode-data-quality-monitoring-dashboard.streamlit.app/](https://leetcode-data-quality-monitoring-dashboard.streamlit.app/)**
>
> 📖 **Local Setup & Execution Guide**: Follow the step-by-step instructions to run locally: **[QUICKSTART.md](QUICKSTART.md)**

## 🏗️ Architecture

![Data Architecture Diagram](docs/architecture.png)

## 🔄 End-to-End Data Pipeline Flow

Defines Databricks setup and workflow jobs with **Asset Bundles** through **[Databricks Workflow Jobs](docs/lakeflow_jobs/workflow.md)**. The Asset Bundle uses `dev` and `prod` targets, mapped to the `leetdev` and `leetprod` catalogs. 

- **Setup** — bootstraps the selected catalog (`leetdev` for `dev`, `leetprod` for `prod`) before the scheduled pipeline runs:
  - Checks whether the catalog is available. If it is not, creates the catalog, the `bronze`, `silver`, and `gold` schemas, and the `storage` and `quarantine` volumes used by the layers.
  - When the catalog setup returns `RUN_NEXT`, initializes the layers in parallel:
    - **Bronze** — creates empty Delta landing datasets for contests, daily questions, question information, topics, and submissions.
    - **Silver** — creates the corresponding Delta datasets and quarantine folders for those five data domains.
    - **Gold** — creates the quarantine summary and detail datasets, then initializes the analytics views for contests, daily questions, questions, topics, and submissions.
  - If the catalog is already available, the setup job records `STOP` and skips the layer-initialization tasks.

- **Test** — runs a Pytest before the Asset Bundle is validated and deployed:
  - Validates Databricks SQL connectivity and authenticated LeetCode session cookies.
  - Checks key LeetCode GraphQL queries and their response data.
  - Verifies that Bronze, Silver, Gold, and quarantine landing folders contain data as expected.
  - Retries failed test runs twice in the **[GitHub Actions pipeline](.github/workflows/deploy_pipeline_databricks.yml)** before deployment continues.

- **Workflow** — The scheduled `Leetcode Pipeline` runs daily at 07:00 in the `Asia/Ho_Chi_Minh` time zone and executes:

  -  **Raw to Bronze** — ingests LeetCode contest, question, daily challenge, topic, and submission data.
  - **Bronze to Silver** — transforms the ingested data and applies data-quality checks; invalid or warning records are retained in Silver quarantine storage.
  - **Silver to Gold** — creates or refreshes the analytics marts using views and materialized views
  - **Quarantine processing** — runs after Bronze-to-Silver and writes quality summaries and issue-level details to Gold

- **Application** — Provides a **Streamlit** dashboard with insight:
  - **[Leetcode Analytics Dashboard](docs/leetcode_analytics_dashboard/analytics.md)**
    - An overview of submissions, acceptance, streaks, and contest activity.
    - Monthly practice and performance metrics.
    - Topic-level analysis, including acceptance, difficulty, runtime, and memory insights.
  - **[Data Quality Monitoring Dashboard](docs/data_quality_monitoring_dashboard/monitoring.md)**
    - Tracks data quality scores and valid, warning, and error records; highlights trends and rule violations, with filters and drill-down into quarantined records.
## 🧩 Data Modeling
### Analytic Tables
![Analytic Tables](docs/data_modeling/analytic_tables.png)

### Quarantine Tables 
![Quarantine Tables](docs/data_modeling/quarantine_tables.png)

## 🛠️ Technology Stack

| **Pipeline Component** | **Production** | **Advantage** |
|---|---|---|
| Data Lakehouse | Databricks on AWS S3 | Zero cost for free-tier account |
| Data governance | Databricks Unity Catalog | Centralized access control and automated data lineage |
| Compute | Serverless | Zero infrastructure management, auto-scaling, and cost efficiency |
| Data processing | PySpark, Spark SQL | High-performance distributed computing for scalable transformations |
| Orchestration | Databricks Workflows (jobs) | Native, fully managed job scheduling and built-in monitoring |
| Dashboard, UI | Streamlit, Plotly | Rapid Python-native development for interactive analytics dashboards |
| CI/CD | GitHub Actions, Databricks Assets Bundle | Automated end-to-end data pipeline CI/CD and seamless repository integration |

## 📂 Project Structure
``` text
.
├── .github/workflows/                   # CI/CD workflow
│   ├── deploy_pipeline_databricks.yml   
├── .streamlit/                          # Secrets accessing to databricks
│   └── secrets.toml
├── docs                                 # Document about this project
├── dashboard/                           # Streamlit application dashboard
│   ├── analytics
│   └── quality
├── pipeline/                            # Python wheel package for running pipeline
│   ├── raw_to_bronze
│   ├── bronze_to_silver
│   ├── silver_to_gold
│   └── quarantine_process
├── resources/                           # Asset Bundle job definitions
│   ├── setup.job.yml
│   └── pipeline.job.yml
├── setup /                              # Python wheel package for initializing assets
│   ├── objects
│   ├── bronze 
│   ├── silver 
│   ├── gold
│   └── secrets
├── tests/                               # Connectivity, query, and landing-file checks
│   ├── cases
│   ├── graphql
│   └── samples
├── utility/                             # Argument parsing, connections, logging, and date helpers
├── .env.example                         # Environment variable template
└── databricks.yml                       # Databricks Asset Bundle configuration
```

## 🔥 Get Started
Follow the instructions to use the project: **[QUICKSTART](QUICKSTART.md)**

