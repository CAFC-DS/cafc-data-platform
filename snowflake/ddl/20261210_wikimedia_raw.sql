-- ============================================================================
--  20261210_wikimedia_raw.sql — raw layer for free player photo references
--  (docs/superpowers/specs/2026-12-10-reep-crosswalk-design.md, "Player
--  photos"). Wikidata says which Commons file is a player's picture (P18);
--  Commons says who took it and under what licence. Only references and
--  licence metadata are stored: image files are never downloaded.
--  Safe to re-run: CREATE ... IF NOT EXISTS only, additive.
--
--  Append-only: a (QID, FILE_NAME) pair that disappears from Wikidata gets a
--  row in ENTITY_IMAGE_REMOVALS; nothing is deleted or updated. "Current"
--  is derived in dbt: a pair with no removal loaded after it.
--
--  Ownership: objects are owned by DEV_ROLE by creation.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS CAFC_DB.WIKIMEDIA_RAW;

-- A row when a (QID, FILE_NAME) pair first appears (or reappears).
CREATE TABLE IF NOT EXISTS CAFC_DB.WIKIMEDIA_RAW.ENTITY_IMAGES (
    QID               VARCHAR       NOT NULL,
    PROPERTY          VARCHAR       NOT NULL,   -- 'P18' (image)
    FILE_NAME         VARCHAR       NOT NULL,   -- Commons file, no 'File:' prefix
    LOAD_ID           VARCHAR,
    INGESTION_RUN_ID  NUMBER,
    LOADED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- A pair that disappeared from Wikidata (image swapped or removed).
CREATE TABLE IF NOT EXISTS CAFC_DB.WIKIMEDIA_RAW.ENTITY_IMAGE_REMOVALS (
    QID        VARCHAR       NOT NULL,
    PROPERTY   VARCHAR       NOT NULL,
    FILE_NAME  VARCHAR       NOT NULL,
    LOAD_ID    VARCHAR,
    LOADED_AT  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Commons imageinfo per file; a new version row only when RECORD_HASH changes.
CREATE TABLE IF NOT EXISTS CAFC_DB.WIKIMEDIA_RAW.COMMONS_FILES (
    FILE_NAME    VARCHAR       NOT NULL,
    RECORD       VARIANT       NOT NULL,   -- full imageinfo incl. extmetadata
    RECORD_HASH  VARCHAR       NOT NULL,   -- sha256 of canonical JSON of RECORD
    LOAD_ID      VARCHAR,
    LOADED_AT    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
