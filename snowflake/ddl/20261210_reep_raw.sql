-- ============================================================================
--  20261210_reep_raw.sql — raw layer for the Reep football-id crosswalk
--  (docs/superpowers/specs/2026-12-10-reep-crosswalk-design.md).
--  Reep is a weekly CC0 release of cross-provider ids (IMPECT, Wyscout,
--  Transfermarkt, ...). Safe to re-run: CREATE ... IF NOT EXISTS only.
--
--  Append-only: raw tables only ever gain rows. A row that disappears from a
--  later release is recorded in REMOVALS, never deleted. The _LANDING_* tables
--  are transient scratch space for one release load, loaded from the stage.
--
--  Ownership: objects are owned by DEV_ROLE by creation. DATA_PLATFORM_ROLE is
--  not provisioned in the real account, so no grants to it are issued here.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS CAFC_DB.REEP_RAW;

CREATE STAGE IF NOT EXISTS CAFC_DB.REEP_RAW.RELEASE_FILES;

-- One row per release stamp.
CREATE TABLE IF NOT EXISTS CAFC_DB.REEP_RAW.RELEASES (
    RELEASE_STAMP     VARCHAR       NOT NULL,
    GENERATED_AT      TIMESTAMP_NTZ,
    MANIFEST_SHA256   VARCHAR,
    ROWS_BRIDGES      NUMBER,
    ROWS_ENTITIES     NUMBER,
    INGESTION_RUN_ID  NUMBER,
    STATUS            VARCHAR,
    LOADED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- A new row whenever any column changes (e.g. a name fix).
CREATE TABLE IF NOT EXISTS CAFC_DB.REEP_RAW.ENTITIES (
    REEP_ID        VARCHAR NOT NULL,
    ENTITY_TYPE    VARCHAR,
    CANONICAL_NAME VARCHAR,
    GENDER         VARCHAR,
    COUNTRY        VARCHAR,
    FIRST_RELEASE  VARCHAR NOT NULL,
    ROW_HASH       VARCHAR NOT NULL
);

-- One row per distinct (reep_id, provider, namespace, external_id).
CREATE TABLE IF NOT EXISTS CAFC_DB.REEP_RAW.BRIDGES (
    REEP_ID        VARCHAR NOT NULL,
    PROVIDER       VARCHAR NOT NULL,
    NAMESPACE      VARCHAR,
    EXTERNAL_ID    VARCHAR NOT NULL,
    ENTITY_TYPE    VARCHAR,
    FIRST_RELEASE  VARCHAR NOT NULL
);

-- Merged Reep ids.
CREATE TABLE IF NOT EXISTS CAFC_DB.REEP_RAW.REDIRECTS (
    FROM_ID        VARCHAR NOT NULL,
    TO_ID          VARCHAR NOT NULL,
    FIRST_RELEASE  VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS CAFC_DB.REEP_RAW.PROVIDER_ALIASES (
    REEP_ID        VARCHAR NOT NULL,
    ALIAS          VARCHAR,
    ALIAS_KIND     VARCHAR,
    FIRST_RELEASE  VARCHAR NOT NULL
);

-- Wikidata id per entity.
CREATE TABLE IF NOT EXISTS CAFC_DB.REEP_RAW.OVERLAY_LINKS (
    REEP_ID        VARCHAR NOT NULL,
    QID            VARCHAR,
    ENTITY_TYPE    VARCHAR,
    FIRST_RELEASE  VARCHAR NOT NULL
);

-- Rows present in an earlier release and absent from this one.
CREATE TABLE IF NOT EXISTS CAFC_DB.REEP_RAW.REMOVALS (
    TABLE_NAME          VARCHAR NOT NULL,
    ROW_KEY             VARIANT NOT NULL,
    REMOVED_IN_RELEASE  VARCHAR NOT NULL
);

-- Landing tables: CSV header columns as VARCHAR, plus the load that wrote them.
CREATE TRANSIENT TABLE IF NOT EXISTS CAFC_DB.REEP_RAW._LANDING_ENTITIES (
    REEP_ID        VARCHAR,
    ENTITY_TYPE    VARCHAR,
    CANONICAL_NAME VARCHAR,
    GENDER         VARCHAR,
    COUNTRY        VARCHAR,
    LOAD_ID        VARCHAR
);

CREATE TRANSIENT TABLE IF NOT EXISTS CAFC_DB.REEP_RAW._LANDING_BRIDGES (
    REEP_ID        VARCHAR,
    PROVIDER       VARCHAR,
    NAMESPACE      VARCHAR,
    EXTERNAL_ID    VARCHAR,
    ENTITY_TYPE    VARCHAR,
    LOAD_ID        VARCHAR
);

CREATE TRANSIENT TABLE IF NOT EXISTS CAFC_DB.REEP_RAW._LANDING_REDIRECTS (
    FROM_ID        VARCHAR,
    TO_ID          VARCHAR,
    LOAD_ID        VARCHAR
);

CREATE TRANSIENT TABLE IF NOT EXISTS CAFC_DB.REEP_RAW._LANDING_PROVIDER_ALIASES (
    REEP_ID        VARCHAR,
    ALIAS          VARCHAR,
    ALIAS_KIND     VARCHAR,
    LOAD_ID        VARCHAR
);

CREATE TRANSIENT TABLE IF NOT EXISTS CAFC_DB.REEP_RAW._LANDING_OVERLAY_LINKS (
    REEP_ID        VARCHAR,
    QID            VARCHAR,
    ENTITY_TYPE    VARCHAR,
    LOAD_ID        VARCHAR
);
