import os

def _serverless_version_check(version_number: str):
    is_serverless = os.environ.get('IS_SERVERLESS', '')
    runtime_version = os.environ.get('DATABRICKS_RUNTIME_VERSION', '')

    # Running locally (e.g. VS Code + Databricks Connect): these env vars only exist on
    # Databricks compute. Spark runs remotely on serverless, and the local .venv pins
    # databricks-connect to match serverless environment version 6, so skip the check.
    if not runtime_version:
        print(f"  Local Databricks Connect session detected; skipping Serverless {version_number} check.")
        return True

    return is_serverless == 'TRUE' and runtime_version.startswith(f'client.{version_number}.')
