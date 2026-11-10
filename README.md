# 🚀 LeetCode Analytics Lakehouse

LeetCode Analytics Lakehouse is a data engineering and analytics project that collects LeetCode problem, topic, daily challenge, contest, and submission data. It processes the data in Databricks and presents personal practice and performance insights in a Streamlit dashboard.

> 🚀 **Live Production Web Application**: 
> **👉 [https://leetcode-analytics-dashboard.streamlit.app/](https://leetcode-analytics-dashboard.streamlit.app/)**
>
> 📖 **Local Setup & Execution Guide**: Follow the step-by-step instructions to run locally: **[QUICKSTART.md](QUICKSTART.md)**

## 🏗️ Architecture

![Data Architecture Diagram](docs/architecture.png)

## 🔄 End-to-End Data Pipeline Flow

- Ingests LeetCode data through its GraphQL endpoint.
- Processes data through a medallion architecture:
  - **Bronze**: raw ingested data.
  - **Silver**: cleaned and transformed data.
  - **Gold**: analytics dimensions and reporting marts.
- Provides a **Streamlit** dashboard with **[insight](docs\dashboard_insight\README.md)**:
  - An overview of submissions, acceptance, streaks, and contest activity.
  - Monthly practice and performance metrics.
  - Topic-level analysis, including acceptance, difficulty, runtime, and memory insights.
- Defines Databricks setup and workflow jobs with **Asset Bundles** through **[Databricks Workflow Jobs](docs\lakeflow_jobs\README.md)**
- **The GitHub Actions** workflows support manual execution. The Databricks deployment workflow also has a scheduled trigger.


## 🧩 Data Modeling
![Data Modeling](docs/data_modeling.png)

## 🛠️ Technology Stack

| **Pipeline Component** | **Production** | **Advantage** |
|---|---|---|
| Data Lakehouse | Databricks on AWS S3 | Zero cost for free-tier account |
| Data governance | Databricks Unity Catalog | Centralized access control and automated data lineage |
| Compute | Serverless | Zero infrastructure management, auto-scaling, and cost efficiency |
| Data processing | PySpark, Spark SQL | High-performance distributed computing for scalable transformations |
| Orchestration | Databricks Workflows (jobs) | Native, fully managed job scheduling and built-in monitoring |
| Dashboard, UI | Streamlit, Plotly | Rapid Python-native development for interactive analytics dashboards |
| CI/CD | GitHub Actions | Automated end-to-end data pipeline CI/CD and seamless repository integration |

## 📂 Project Structure

```text
.
├── .github/workflows/                   # CI/CD workflow
│   ├── deploy_pipeline_databricks.yml
│   └── deploy_pipeline_python.yml
├── .streamlit/                          # Secrets accessing to databricks
├── docs/                                # Document about this project
├── resources/
│   ├── setup.job.yml                    # Unity Catalog and layer setup job
│   └── workflow.job.yml                 # Workflow data job
├── src/                                 # Notebooks, Python source code
│   ├── notebook/
│   │   ├── pipeline                     # Databricks pipeline notebooks
│   │   ├── setup                        # Databricks setup notebooks
│   │   └── main.job.yml                 # Main pipeline job
│   ├── scripts/                         # Python scripts served for testing in terminal
│   │   ├── pipeline                     
│   │   ├── setup
│   │   └── main.py
│   ├── streamlits/page                  # Dashboard pages and visualizations
│   └── utility                          # Shared configuration and helpers
├── tests/                               # Databricks and LeetCode access checks
├── app                                  # Streamlit dashboard entry point
├── databricks.yml                       # Databricks Asset Bundle configuration
├── .env.example                         # Environment variable template
└── pyproject.toml                       # Dependencies and project settings
```

## 🔥 Get Started
Follow the instructions to use the project: **[QUICKSTART](QUICKSTART.md)**