-- ============================================================================
--  20261208_skillcorner_raw_v2.sql
--  Raw landing tables for the rebuilt SkillCorner pipeline
--  (python/extract/skillcorner/sync.py; design in
--  docs/superpowers/specs/2026-12-08-skillcorner-weekly-pipeline-design.md).
--
--  Every API row is stored verbatim in RECORD (VARIANT), so new or renamed
--  SkillCorner columns never break a load; dbt staging types them.
--
--  Append-only. A "load" is one season x dataset pull, sharing one LOAD_ID.
--  When SkillCorner reprocesses a season, the whole season is pulled again
--  and appended as a new LOAD_ID; dbt keeps the latest per season. Nothing
--  here is ever updated or deleted.
--
--  Grain of RECORD:
--    PHYSICAL_PLAYER_MATCH  player x match (match totals; full/h1/h2 x all/tip/otip as columns)
--    GI_PLAYER_MATCH        player x match, one GI_FAMILY per row (5 families, variant splits as columns)
--    GI_DYNAMIC_EVENTS      one event (per-match /dynamic_events/ CSV; all values strings)
--    MATCHES                one match
--    COMPETITION_EDITIONS   one licensed season, per run
--    DATA_COLLECTIONS       one /data_collections/ response per season (reprocessing watermark)
--
--  DYNAMIC_EVENTS_STATUS records per-match outcomes (loaded / http_<code>) so
--  matches with no events are not re-requested every week.
--
--  The legacy PHYSICAL_SUMMARY table in this schema is left untouched; its
--  snapshot lives in SKILLCORNER_ARCHIVE (20261208_skillcorner_archive_physical_summary.sql).
--
--  Idempotent: CREATE ... IF NOT EXISTS. DEV_ROLE owns by creation
--  (DATA_PLATFORM_ROLE is not provisioned in this account).
-- ============================================================================

USE DATABASE CAFC_DB;
USE SCHEMA SKILLCORNER_RAW;

CREATE TABLE IF NOT EXISTS PHYSICAL_PLAYER_MATCH (
    LOAD_ID                VARCHAR       NOT NULL,
    INGESTION_RUN_ID       NUMBER        NOT NULL,
    COMPETITION_EDITION_ID NUMBER        NOT NULL,
    DATA_VERSION           VARCHAR,
    REQUEST_PARAMS         VARIANT,
    WATERMARK_HASH         VARCHAR,
    LOADED_AT              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    RECORD                 VARIANT       NOT NULL
);

CREATE TABLE IF NOT EXISTS GI_PLAYER_MATCH (
    LOAD_ID                VARCHAR       NOT NULL,
    INGESTION_RUN_ID       NUMBER        NOT NULL,
    COMPETITION_EDITION_ID NUMBER        NOT NULL,
    GI_FAMILY              VARCHAR       NOT NULL,
    DATA_VERSION           VARCHAR,
    REQUEST_PARAMS         VARIANT,
    WATERMARK_HASH         VARCHAR,
    LOADED_AT              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    RECORD                 VARIANT       NOT NULL
);

CREATE TABLE IF NOT EXISTS GI_DYNAMIC_EVENTS (
    LOAD_ID                VARCHAR       NOT NULL,
    INGESTION_RUN_ID       NUMBER        NOT NULL,
    COMPETITION_EDITION_ID NUMBER        NOT NULL,
    MATCH_ID               NUMBER        NOT NULL,
    DATA_VERSION           VARCHAR,
    REQUEST_PARAMS         VARIANT,
    WATERMARK_HASH         VARCHAR,
    LOADED_AT              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    RECORD                 VARIANT       NOT NULL
);

CREATE TABLE IF NOT EXISTS MATCHES (
    LOAD_ID                VARCHAR       NOT NULL,
    INGESTION_RUN_ID       NUMBER        NOT NULL,
    COMPETITION_EDITION_ID NUMBER        NOT NULL,
    DATA_VERSION           VARCHAR,
    REQUEST_PARAMS         VARIANT,
    WATERMARK_HASH         VARCHAR,
    LOADED_AT              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    RECORD                 VARIANT       NOT NULL
);

CREATE TABLE IF NOT EXISTS COMPETITION_EDITIONS (
    LOAD_ID                VARCHAR       NOT NULL,
    INGESTION_RUN_ID       NUMBER        NOT NULL,
    COMPETITION_EDITION_ID NUMBER        NOT NULL,
    PHYSICAL_LICENSED      BOOLEAN,
    GI_LICENSED            BOOLEAN,
    DATA_VERSION           VARCHAR,
    REQUEST_PARAMS         VARIANT,
    WATERMARK_HASH         VARCHAR,
    LOADED_AT              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    RECORD                 VARIANT       NOT NULL
);

CREATE TABLE IF NOT EXISTS DATA_COLLECTIONS (
    LOAD_ID                VARCHAR       NOT NULL,
    INGESTION_RUN_ID       NUMBER        NOT NULL,
    COMPETITION_EDITION_ID NUMBER        NOT NULL,
    DATA_VERSION           VARCHAR,
    REQUEST_PARAMS         VARIANT,
    WATERMARK_HASH         VARCHAR,
    LOADED_AT              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    RECORD                 VARIANT       NOT NULL
);

CREATE TABLE IF NOT EXISTS DYNAMIC_EVENTS_STATUS (
    MATCH_ID               NUMBER        NOT NULL,
    COMPETITION_EDITION_ID NUMBER        NOT NULL,
    STATUS                 VARCHAR       NOT NULL,   -- 'loaded' | 'http_<code>'
    ROW_COUNT              NUMBER,
    INGESTION_RUN_ID       NUMBER        NOT NULL,
    CHECKED_AT             TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
