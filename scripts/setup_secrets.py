import os
from pathlib import Path
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import ResourceAlreadyExists
from dotenv import load_dotenv
from ravenry.secrets_helper import collect_secret_payloads

SCOPE_NAME = "ravenry"

def run():
    load_dotenv()
    payloads = collect_secret_payloads(dict(os.environ), Path("certs"))
    w = WorkspaceClient()

    try:
        w.secrets.create_scope(scope=SCOPE_NAME)
        print(f"Created secret scope: {SCOPE_NAME}")
    except ResourceAlreadyExists:
        print(f"Secret scope '{SCOPE_NAME}' already exists. Updating keys...")

    for key, value in payloads.items():
        w.secrets.put_secret(scope=SCOPE_NAME, key=key, string_value=value)
        print(f"Saved secret: {SCOPE_NAME}/{key}")

if __name__ == "__main__":
    run()