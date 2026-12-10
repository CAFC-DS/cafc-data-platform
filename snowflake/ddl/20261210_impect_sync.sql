-- ============================================================================
--  20261210_impect_sync.sql — additive objects for the impect-sync Railway service
--  (docs/superpowers/specs/2026-12-09-impect-weekly-refresh-design.md).
--  Safe to re-run: CREATE ... IF NOT EXISTS, ADD COLUMN IF NOT EXISTS.
-- ============================================================================

-- Match-level player KPIs for every league. The first 13 columns use the same
-- names as CHAMPIONSHIP_PLAYER_KPIS so staging can union the two.
CREATE TABLE IF NOT EXISTS CAFC_DB.IMPECT_RAW.MATCH_PLAYER_KPIS (
    MATCHID           NUMBER        NOT NULL,
    ITERATIONID       NUMBER,
    COMPETITIONID     NUMBER,
    SEASON            VARCHAR,
    SCHEDULEDDATE     VARCHAR,
    SQUADSIDE         VARCHAR,
    SQUADID           NUMBER,
    PLAYERID          NUMBER        NOT NULL,
    POSITION          VARCHAR,
    PLAYDURATION      FLOAT,
    MATCHSHARE        FLOAT,
    KPIID             NUMBER        NOT NULL,
    VALUE             FLOAT,
    INGESTION_RUN_ID  NUMBER,
    LOADED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS CAFC_DB.IMPECT_RAW.MATCH_SQUAD_KPIS (
    MATCHID           NUMBER        NOT NULL,
    ITERATIONID       NUMBER,
    SQUADSIDE         VARCHAR,
    SQUADID           NUMBER        NOT NULL,
    KPIID             NUMBER        NOT NULL,
    VALUE             FLOAT,
    INGESTION_RUN_ID  NUMBER,
    LOADED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- IMPECT player/squad merges and deletes, for a person to action with
-- python/identity/merge.py. CAFC ids are append-only; nothing merges automatically.
CREATE TABLE IF NOT EXISTS CAFC_DB.CORE.IMPECT_MERGE_REVIEW (
    ENTITY            VARCHAR       NOT NULL,   -- PLAYER | SQUAD
    SOURCE_ID         NUMBER        NOT NULL,
    MERGED_ID         NUMBER,
    CHANGE_TYPE       VARCHAR       NOT NULL,   -- MERGED | DELETED
    SEEN_AT           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    INGESTION_RUN_ID  NUMBER,
    RESOLVED_AT       TIMESTAMP_NTZ
);

-- Queue: why a match is queued, in what order, and its competition (set pieces
-- are fetched for the Championship, competition 41). Existing rows default to
-- the backfill they came from.
ALTER TABLE CAFC_DB.CORE.IMPECT_EVENT_BACKFILL_QUEUE ADD COLUMN IF NOT EXISTS REASON VARCHAR DEFAULT 'backfill';
ALTER TABLE CAFC_DB.CORE.IMPECT_EVENT_BACKFILL_QUEUE ADD COLUMN IF NOT EXISTS PRIORITY NUMBER DEFAULT 4;
ALTER TABLE CAFC_DB.CORE.IMPECT_EVENT_BACKFILL_QUEUE ADD COLUMN IF NOT EXISTS COMPETITION_ID NUMBER;

-- Close runs left RUNNING by killed processes (3,911 as of 2026-12-09, mostly backfill workers).
UPDATE CAFC_DB.CORE.INGESTION_RUNS
   SET STATUS = 'ABANDONED', FINISHED_AT = CURRENT_TIMESTAMP()
 WHERE STATUS = 'RUNNING'
   AND STARTED_AT < DATEADD(day, -2, CURRENT_TIMESTAMP());

-- Fill COMPETITION_ID for rows queued before this migration (set pieces need it).
UPDATE CAFC_DB.CORE.IMPECT_EVENT_BACKFILL_QUEUE q
   SET COMPETITION_ID = i."COMPETITION.ID"
  FROM CAFC_DB.IMPECT_RAW.ITERATIONS i
 WHERE i.ID = q.ITERATION_ID
   AND q.COMPETITION_ID IS NULL;

-- IMPECT squad ratings per iteration and rating date (never loaded before; the
-- weekly season stage replaces each live iteration's rows).
CREATE TABLE IF NOT EXISTS CAFC_DB.IMPECT_RAW.SQUAD_RATINGS (
    ITERATION_ID      NUMBER        NOT NULL,
    RATING_DATE       DATE,
    SQUAD_ID          NUMBER        NOT NULL,
    VALUE             FLOAT,
    INGESTION_RUN_ID  NUMBER,
    LOADED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- core_player_fixture_kpis now uses LOADED_AT as its incremental cursor. dbt
-- builds the incremental temp view before append_new_columns runs, so the
-- column must exist before the first build (NULL for rows already there).
ALTER TABLE IF EXISTS CAFC_DB.CORE.CORE_PLAYER_FIXTURE_KPIS ADD COLUMN IF NOT EXISTS LOADED_AT TIMESTAMP_NTZ;
