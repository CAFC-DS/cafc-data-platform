-- ============================================================================
--  20261208_skillcorner_archive_physical_summary.sql
--  Preserves the legacy SkillCorner physical table before the SkillCorner
--  pipeline is rebuilt.
--
--  Why: checked live 2026-12-08, the club's SkillCorner account no longer has
--  physical access to Championship 2025/26 (competition_edition 1216). Every
--  /match/{id}/physical/ call for it returns 403. Its 556 matches / 15,958
--  player rows exist only in SKILLCORNER_RAW.PHYSICAL_SUMMARY and cannot be
--  re-downloaded. The other six editions in that table (559, 795, 890, 893,
--  894, 937) are still licensed.
--
--  The clone is a full, independent copy: later changes to (or a drop of) the
--  source table do not affect it. Treat it as read-only; never truncate,
--  reload or drop it.
--
--  Grain: one row per (MATCH_ID, PLAYER_ID), the 178-column per-match CSV
--  layout from GET /match/{id}/physical/ (column names cleaned to
--  UPPER_SNAKE). Loaded 2026-07-27..30 by
--  python/extract/skillcorner/load_physical_summary.py.
--
--  Idempotent: IF NOT EXISTS on both objects, so re-running never replaces
--  the snapshot.
-- ============================================================================

USE DATABASE CAFC_DB;

CREATE SCHEMA IF NOT EXISTS CAFC_DB.SKILLCORNER_ARCHIVE
  COMMENT = 'Read-only snapshots of SkillCorner data the club can no longer re-download. Never edit or reload.';

CREATE TABLE IF NOT EXISTS CAFC_DB.SKILLCORNER_ARCHIVE.PHYSICAL_SUMMARY_2026_12_08
  CLONE CAFC_DB.SKILLCORNER_RAW.PHYSICAL_SUMMARY;

COMMENT ON TABLE CAFC_DB.SKILLCORNER_ARCHIVE.PHYSICAL_SUMMARY_2026_12_08 IS
  'Snapshot 2026-12-08 of SKILLCORNER_RAW.PHYSICAL_SUMMARY (84,849 rows, 2,995 matches, 7 editions). Championship 2025/26 (edition 1216) physical is no longer licensed: this is the only copy. Read-only.';
