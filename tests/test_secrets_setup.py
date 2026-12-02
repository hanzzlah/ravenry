import pytest
from ravenry.secrets_helper import collect_secret_payloads

def test_collect_secret_payloads(tmp_path):
    (tmp_path / "ca.pem").write_text("CA_DATA")
    (tmp_path / "service.cert").write_text("CERT_DATA")
    (tmp_path / "service.key").write_text("KEY_DATA")

    env = {
        "SUPABASE_DB_URL": "postgresql://user:pass@host:5432/postgres",
        "AIVEN_BOOTSTRAP_SERVER": "kafka.aivencloud.com:12345",
    }
    secrets = collect_secret_payloads(env, tmp_path)

    assert secrets == {
        "supabase_db_url": "postgresql://user:pass@host:5432/postgres",
        "aiven_bootstrap_server": "kafka.aivencloud.com:12345",
        "aiven_ca_pem": "CA_DATA",
        "aiven_service_cert": "CERT_DATA",
        "aiven_service_key": "KEY_DATA",
    }

def test_collect_secret_payloads_missing_env(tmp_path):
    with pytest.raises(ValueError, match="SUPABASE_DB_URL"):
        collect_secret_payloads({}, tmp_path)