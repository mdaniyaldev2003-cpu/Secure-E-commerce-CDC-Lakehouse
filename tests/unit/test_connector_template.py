import json
from pathlib import Path


def test_debezium_template_uses_no_data_snapshot_and_has_no_password():
    root = Path(__file__).resolve().parents[2]
    document = json.loads((root / "configs/debezium/mysql-connector.example.json").read_text())
    config = document["config"]
    assert config["connector.class"] == "io.debezium.connector.mysql.MySqlConnector"
    assert config["snapshot.mode"] == "no_data"
    assert config["database.password"] == "REPLACED_BY_REGISTER_SCRIPT"
    assert "ecommerce.cdc_demo_events" in config["table.include.list"]
