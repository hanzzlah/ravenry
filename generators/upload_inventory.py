import csv
import io
import os
from datetime import datetime, timezone
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv
from ravenry.inventory import build_inventory_rows

load_dotenv()

def run():
    raw_volume_path = os.getenv("DATABRICKS_VOLUME_PATH")
    if not raw_volume_path:
        raise ValueError("DATABRICKS_VOLUME_PATH environment variable is not set")
    print(f"Using DATABRICKS_VOLUME_PATH: {raw_volume_path}")
    volume_path = raw_volume_path.strip().rstrip("/")
    rows = build_inventory_rows()

    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)

    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    target_file = f"{volume_path}/inventory/inventory_{ts}.csv"
    print(f"Uploading to {target_file}")

    w = WorkspaceClient()
    w.files.upload(target_file, io.BytesIO(buf.getvalue().encode("utf-8")), overwrite=True)
    print(f"Uploaded {len(rows)} inventory rows to {target_file}")

if __name__ == "__main__":
    run()