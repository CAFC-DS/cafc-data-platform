import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DDL = (ROOT / "snowflake/ddl/20261210_wikimedia_raw.sql").read_text()


def test_tables_declared():
    for t in ("ENTITY_IMAGES", "ENTITY_IMAGE_REMOVALS", "COMMONS_FILES"):
        assert f"CREATE TABLE IF NOT EXISTS CAFC_DB.WIKIMEDIA_RAW.{t}" in DDL


def test_schema_declared():
    assert "CREATE SCHEMA IF NOT EXISTS CAFC_DB.WIKIMEDIA_RAW" in DDL


def test_spec_columns():
    for col in ("QID", "PROPERTY", "FILE_NAME", "LOAD_ID", "INGESTION_RUN_ID", "LOADED_AT",
                "RECORD", "RECORD_HASH"):
        assert re.search(rf"\b{col}\b", DDL)


def test_no_destructive_statements():
    assert not re.search(r"\b(DROP|TRUNCATE|DELETE|UPDATE)\b", DDL, re.I)
