# Databricks CLI Guide

The Databricks CLI authenticates your local machine with a Databricks workspace and manages Databricks Asset Bundles. This project uses the CLI to validate bundles, deploy jobs, and run pipelines in Databricks.

## 1. Requirements

- Windows 10/11, Windows Terminal, or PowerShell
- Access to a Databricks workspace
- Permission to create, deploy, and run the selected Asset Bundle target

## 2. Installation on Windows

Open PowerShell or Windows Terminal and run:

```powershell
winget search databricks
winget install Databricks.DatabricksCLI
```

Restart the terminal after installation, then verify the CLI:

```powershell
databricks -v
```

To update the CLI with WinGet:

```powershell
winget upgrade Databricks.DatabricksCLI
```

If `databricks` is not recognized after installation, restart the terminal or sign out and back in to Windows to reload the `PATH` environment variable.

## 3. Authenticate with a workspace

Replace `<workspace-url>` with the workspace URL, and `<your_profile>` you can set a specific name

```powershell
databricks auth login --host <workspace-url> --profile <your_profile>
```

The CLI opens a browser for sign-in and stores the local authentication configuration in the default profile.

Check the configured profiles:

```powershell
databricks auth profiles
```

## Databricks documentation

- [Install the Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install)
- [Authenticate the Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/authentication)
- [Configure profiles](https://docs.databricks.com/aws/en/dev-tools/auth/config-profiles)
- [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
