"""The IMPECT sync migration is additive: new tables, new queue columns, no drops."""
import re
from pathlib import Path

DDL = (Path(__file__).resolve().parents[1] / "snowflake/ddl/20261210_impect_sync.sql").read_text()


def test_new_tables_declared():
    for t in ("IMPECT_RAW.MATCH_PLAYER_KPIS", "IMPECT_RAW.MATCH_SQUAD_KPIS", "CORE.IMPECT_MERGE_REVIEW",
              "IMPECT_RAW.SQUAD_RATINGS"):
        assert f"CREATE TABLE IF NOT EXISTS CAFC_DB.{t}" in DDL


def test_queue_columns_added_idempotently():
    for c in ("REASON", "PRIORITY", "COMPETITION_ID"):
        assert f"ADD COLUMN IF NOT EXISTS {c}" in DDL


def test_no_destructive_statements():
    assert not re.search(r"\b(DROP|TRUNCATE)\b", DDL, re.I)


def test_fixture_kpis_gets_loaded_at_before_the_first_incremental_build():
    assert "ALTER TABLE IF EXISTS CAFC_DB.CORE.CORE_PLAYER_FIXTURE_KPIS ADD COLUMN IF NOT EXISTS LOADED_AT" in DDL
