from pathlib import Path

CERT_KEY_MAP = {
    "aiven_ca_pem": "ca.pem",
    "aiven_service_cert": "service.cert",
    "aiven_service_key": "service.key",
}

def collect_secret_payloads(env: dict[str, str], cert_dir: Path) -> dict[str, str]:
    db_url = (env.get("SUPABASE_DB_URL") or "").strip()
    bootstrap = (env.get("AIVEN_BOOTSTRAP_SERVER") or "").strip()

    if not db_url:
        raise ValueError("Missing SUPABASE_DB_URL in environment.")
    if not bootstrap:
        raise ValueError("Missing AIVEN_BOOTSTRAP_SERVER in environment.")

    payloads = {
        "supabase_db_url": db_url,
        "aiven_bootstrap_server": bootstrap,
    }

    for secret_key, filename in CERT_KEY_MAP.items():
        cert_path = cert_dir / filename
        if not cert_path.exists():
            raise FileNotFoundError(f"Missing certificate file: {cert_path}")
        payloads[secret_key] = cert_path.read_text(encoding="utf-8").strip()

    return payloads