## 📌 Prerequisites

- Python 3.12.x
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- A Databricks workspace with permissions to use Databricks Connect/serverless compute, Unity Catalog, and a SQL warehouse
- **[Databricks CLI](docs/token_credential/databricks_cli.md)** using when deploying or running the bundle from your local machine
- **[LeetCode Session](docs/token_credential/leetcode_session_csrf_token.md)** credentials for data ingestion in pipeline
- **[Databricks Credentials](docs/token_credential/databricks_credentials.md)** for using SQL Warehouse in dashboard

## ⚙️ Local Setup

1. Create and activate a virtual environment, then install the project dependencies:

   ```bash
   python -m venv .venv
   ```

   On Windows:

   ```powershell
   .venv\Scripts\Activate.ps1
   ```

   On macOS/Linux:

   ```bash
   source .venv/bin/activate
   ```

   Install the requirements and test package:

   ```bash
   python -m pip install -r requirements.txt
   python -m pip install -e ./tests
   ```

2. Create a `.env` file from the example:

   ```bash
   cp .env.example .env
   ```

   Add your  **[LeetCode](docs/token_credential/leetcode_session_csrf_token.md)** tokens in .env file:

   ```dotenv
   LEETCODE_CSRF_TOKEN="your-leetcode-csrf-token"
   LEETCODE_SESSION="your-leetcode-session"
   ```

3. Create a `secrets.toml` file in `.streamlit/`

   ```bash
   ni .streamlit/secrets.toml
   ```
   
   Add your **[Databricks SQL connection](docs/token_credential/databricks_credentials.md)** credentials in `.streamlit/secrets.toml`:

   ```toml
   DATABRICKS_HOST = "your-workspace-host"
   DATABRICKS_HTTP_PATH = "your-sql-warehouse-http-path"
   DATABRICKS_TOKEN = "your-databricks-access-token"
   ```


## 🚀 Run the Data Pipeline

Deploy and run the project on Databricks with Asset Bundles.

1. Validate your Databricks workspace:
   ```bash
   databricks bundle validate -t prod
   ```
2. Deploy the project in your databricks workspace:
   ```bash
   databricks bundle deploy -t prod
   ```

3. Check whether the `leetprod` catalog already exists:

   ```bash
   databricks catalogs get leetprod
   ```

   If the catalog is missing, run the setup job first:

   ```bash
   databricks bundle run -t prod setup
   ```

   Wait for the setup job to finish successfully. It creates the `leetprod` catalog and the required Bronze, Silver, Gold, and quarantine assets.

   If `leetprod` already exists, skip the setup job.

4. Run the test suite:

   ```bash
   run_test \
     --catalog leetprod \
     --bronze bronze \
     --silver silver \
     --gold gold \
     --storage storage \
     --quarantine quarantine
   ```

   Make sure the Databricks CLI is authenticated and the catalog assets have been set up. For the development target, change `--catalog leetprod` to `--catalog leetdev`.

5. Run the pipeline job:

   ```bash
   databricks bundle run -t prod pipeline
   ```

The bundle defines `leetdev` as the development catalog and `leetprod` as the production catalog. Use `-t dev` instead of `-t prod` for the development target.

## 📊 Run the Dashboard

After the Gold data has been created and is accessible through the **[Databricks Workflow Jobs](docs/lakeflow_jobs/workflow.md)**, start the app:

### LeetCode Analytics Dashboard

```bash
streamlit run dashboard/analytics/app.py
```

Streamlit opens the dashboard in your browser. The app connects to the Gold schema and displays the Overview, Monthly performance, and Topic analysis tabs.

### Data Quality Monitoring Dashboard

```bash
streamlit run dashboard/quality/app.py
```

Streamlit opens the dashboard in your browser. The data-quality dashboard connects to the Gold schema and displays quality KPIs, quality trends, rule violations, and quarantine records.