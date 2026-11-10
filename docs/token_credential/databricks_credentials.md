# How to Get Databricks Credentials

This project needs three values to connect to a workspace and SQL warehouse:

| Variable | Where to get it | Purpose |
|---|---|---|
| `DATABRICKS_HOST` | Databricks workspace URL | Identifies the workspace |
| `DATABRICKS_HTTP_PATH` | SQL warehouse connection details | Identifies the warehouse for the SQL connection |
| `DATABRICKS_TOKEN` | Workspace personal access token (PAT) | Authenticates the connection |

You need access to the workspace and permission to use a SQL warehouse. If you cannot find the token creation option or connect to a warehouse, ask your workspace administrator to grant access or check the workspace policies.

## 1. Get `DATABRICKS_HOST`

1. Sign in to the Databricks workspace you want to use.
2. Copy the workspace URL from your browser's address bar.
3. Use that URL as `DATABRICKS_HOST`, for example:

   ```text
   https://<workspace-host>
   ```

   Use the workspace URL, not a general sign-in page URL, SQL warehouse URL, or Databricks account console URL.

## 2. Get `DATABRICKS_HTTP_PATH`

1. In the workspace, open **SQL** > **SQL Warehouses**.
2. Select a warehouse that you have permission to use.
3. Open the **Connection details** tab or section.
4. Copy the **HTTP Path** exactly as shown. It usually looks like this:

   ```text
   /sql/1.0/warehouses/<warehouse-id>
   ```

   Do not substitute the workspace URL, warehouse name, or **Server hostname**.

## 3. Create `DATABRICKS_TOKEN`

1. In the Databricks workspace, click your username in the top bar and select **Settings**.
2. Open **Developer**.
3. Under **Access tokens**, select **Manage**.
4. Select **Generate new token**, give it a recognizable name, and choose a lifetime that complies with your workspace policies.
5. If prompted to select permissions, choose scopes appropriate to your workspace policies and the project's connection needs.
6. Generate the token, then copy and store it securely right away. Databricks displays the token value only when it is created; if you lose it, create a new token.

An access token is secret. Do not share it or put it in source code or documentation.

## Save the values in `.env`

In the project root, add the three values to `.env` and `.streamlit/secrets.toml`:

```dotenv
DATABRICKS_HOST="https://<workspace-host>"
DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/<warehouse-id>"
DATABRICKS_TOKEN="<personal-access-token>"
```

Replace the parts in `<...>` with your actual values. Do not include the angle brackets. Keep the quotation marks to match `.env.example`.

## Security and troubleshooting

- Do not commit `.env`, post the token to GitHub, include it in screenshots, or send it in messages.
- This project uses `DATABRICKS_TOKEN` for its connection. If your workspace does not allow PAT creation or use, contact your administrator; do not try to bypass its authentication policies.
- A PAT may expire, be revoked, or be disabled under workspace policies. If a connection is rejected, verify the workspace, token lifetime, and token permissions.
- If a token is exposed, revoke it under **Access tokens** if possible and create a replacement. Update `.env` and any deployment environments that use the token.
- Databricks recommends OAuth where appropriate. This guide describes PATs because the project's current configuration uses a `DATABRICKS_TOKEN` variable.

## Databricks documentation

- [Get connection details for a Databricks compute resource](https://docs.databricks.com/aws/en/integrations/compute-details)
- [Authenticate with Databricks personal access tokens](https://docs.databricks.com/aws/en/dev-tools/auth/pat)
