import re
from pathlib import Path

from python.extract.fmdb.entities import ENTITIES

ROOT = Path(__file__).resolve().parents[1]
DDL = (ROOT / "snowflake/ddl/20261210_fmdb_raw.sql").read_text()
S = "CAFC_DB.FMDB_RAW"


def test_every_entity_table_declared_with_versioned_columns():
    for e in ENTITIES.values():
        m = re.search(rf"CREATE TABLE IF NOT EXISTS {S}\.{e.table} \((.*?)\n\);", DDL, re.S)
        assert m, e.table
        for col in ("FMDB_ID", "RECORD_HASH", "RECORD", "FMDB_UPDATED_AT", "LOAD_ID",
                    "INGESTION_RUN_ID", "API_VERSION", "LOADED_AT"):
            assert re.search(rf"\b{col}\b", m.group(1)), (e.table, col)


def test_support_tables_declared():
    for t in ("SEEN", "API_SPECS", "KITS", "LOADS"):
        assert f"CREATE TABLE IF NOT EXISTS {S}.{t}" in DDL


def test_landing_is_transient():
    assert f"CREATE TRANSIENT TABLE IF NOT EXISTS {S}._LANDING" in DDL


def test_schema_and_stage():
    assert f"CREATE SCHEMA IF NOT EXISTS {S}" in DDL
    assert f"CREATE STAGE IF NOT EXISTS {S}.LANDING" in DDL


def test_no_destructive_statements():
    assert not re.search(r"\b(DROP|TRUNCATE)\b", DDL, re.I)
