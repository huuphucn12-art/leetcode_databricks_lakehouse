## 📌 Prerequisites

- Python 3.13.x
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- A Databricks workspace with permissions to use Databricks Connect/serverless compute, Unity Catalog, and a SQL warehouse
- Databricks CLI, if deploying or running the bundle from your local machine
- LeetCode session credentials for data ingestion
- For more help: **[databricks_credentials](docs\token_credential\databricks_credentials.md)** | **[leetcode_cookies](docs\token_credential\leetcode_session_csrf_token.md)**

## ⚙️ Local Setup

1. Install the project dependencies:

   ```bash
   uv sync --dev
   ```

2. Create a `.env` file from the example:

   ```bash
   cp .env.example .env
   ```

   Add your **[Databricks](docs\token_credential\databricks_credentials.md)** and **[LeetCode](docs\token_credential\leetcode_session_csrf_token.md)** credentials:

   ```dotenv
   DATABRICKS_HOST="your-workspace-host"
   DATABRICKS_HTTP_PATH="your-sql-warehouse-http-path"
   DATABRICKS_TOKEN="your-databricks-access-token"

   LEETCODE_CSRF_TOKEN="your-leetcode-csrf-token"
   LEETCODE_SESSION="your-leetcode-session"
   ```

   Keep these values private. `.env` is excluded from version control.

3. Create a `secrets.toml` file in `.streamlit/`

   ```bash
   ni .streamlit/secretss.toml
   ```
   
   Configure the dashboard's Databricks SQL connection in `.streamlit/secrets.toml`:

   ```toml
   DATABRICKS_HOST = "your-workspace-host"
   DATABRICKS_HTTP_PATH = "your-sql-warehouse-http-path"
   DATABRICKS_TOKEN = "your-databricks-access-token"
   ```

   This secrets file is also excluded from version control.


## 🚀 Run the Data Pipeline

There are two ways to run the data pipeline:

### Option 1: Deploy and run on Databricks with Asset Bundles (recommend)
![Databricks Jobs](docs\evidence\databricks_jobs_success.png)

1. In PowerShell, from the project root, load the keys from `.env` into the current process:

   ```powershell
   Get-Content .env | Foreach-Object {
       if ($_ -match "^\s*([^#=\s]+)\s*=\s*(.*)\s*$") {
           $name = $Matches[1]
           $value = $Matches[2].Trim('"').Trim("'")
           [System.Environment]::SetEnvironmentVariable($name, $value, "Process")
       }
   }
   ```

   Keep this PowerShell window open for the following commands; the environment variables are scoped to that process.

2. Validate your Databricks workspace:
   ```bash
   databricks bundle validate -t prod
   ```
3. Deploy the project in your databricks workspace:
   ```bash
   databricks bundle deploy -t prod
   ```

3. Run the pipeline job:

   ```bash
   databricks bundle run -t prod Leetcode_Pipeline
   ```

The bundle defines `leetdev` as the development catalog and `leetprod` as the production catalog. Use `-t dev` instead of `-t prod` for the development target. 

The bundle defines a setup job and a data workflow job; the main pipeline job runs setup before the workflow.
### Option 2: Run locally with Python
![Python Scripts](docs\evidence\python_scripts_success.png)
- To run the Python pipeline locally, first configure the `.env` variables above and authenticate with Databricks. Then run in terminal:

   ```bash
   uv run python src/scripts/main.py
   ```

The script initializes the Databricks connections and Unity Catalog objects, then executes the raw-to-Bronze, Bronze-to-Silver, and Silver-to-Gold processing steps.

Python application currently sets **CATALOG_NAME** to **leetprod** in src/utility/config.py. Before running a development deployment, make sure the Python configuration, bundle target, and catalog permissions refer to the intended catalog **leetdev**.

## 📊 Run the Dashboard

After the Gold data has been created and is accessible through the **[Databricks Workflow Jobs](docs\evidence\jobs_success.png)** or **[Python scripts](docs\evidence\scripts_success.png)**, start the app:

```bash
uv run streamlit run app.py
```

Streamlit opens the dashboard in your browser. The app connects to the Gold schema and displays the Overview, Monthly performance, and Topic analysis tabs.