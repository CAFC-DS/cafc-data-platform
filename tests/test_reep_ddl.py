import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DDL = (ROOT / "snowflake/ddl/20261210_reep_raw.sql").read_text()


def test_tables_declared():
    for t in ("RELEASES", "ENTITIES", "BRIDGES", "REDIRECTS", "PROVIDER_ALIASES", "OVERLAY_LINKS", "REMOVALS"):
        assert f"CREATE TABLE IF NOT EXISTS CAFC_DB.REEP_RAW.{t}" in DDL


def test_landing_tables_are_transient():
    for t in ("ENTITIES", "BRIDGES", "REDIRECTS", "PROVIDER_ALIASES", "OVERLAY_LINKS"):
        assert f"CREATE TRANSIENT TABLE IF NOT EXISTS CAFC_DB.REEP_RAW._LANDING_{t}" in DDL


def test_stage_declared():
    assert "CREATE STAGE IF NOT EXISTS CAFC_DB.REEP_RAW.RELEASE_FILES" in DDL


def test_no_destructive_statements():
    assert not re.search(r"\b(DROP|TRUNCATE)\b", DDL, re.I)
