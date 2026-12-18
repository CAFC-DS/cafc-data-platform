-- ============================================================================
--  20261218_player_identity_holds.sql
--  CORE.PLAYER_IDENTITY_HOLDS: external players a person has put on hold.
--
--  The identity matcher neither links nor mints a held player (outcome HELD),
--  so placeholder names ("Trialist C") and possible duplicates wait here for
--  review instead of becoming new CAFC players. An override still wins over a
--  hold.
--
--  Resolving a hold:
--    - Same person as an existing player: insert a PLAYER_IDENTITY_OVERRIDES
--      row, then set STATUS = 'RESOLVED'.
--    - Genuinely new: set STATUS = 'RELEASED'; the next run mints them.
--    - Junk (placeholder): leave STATUS = 'HELD', or set 'IGNORED'.
--  Only STATUS = 'HELD' or 'IGNORED' blocks the matcher.
--
--  Idempotent: CREATE ... IF NOT EXISTS.
-- ============================================================================

CREATE TABLE IF NOT EXISTS CAFC_DB.CORE.PLAYER_IDENTITY_HOLDS (
  SOURCE_SYSTEM      VARCHAR(50)    NOT NULL  COMMENT 'e.g. "IMPECT".',
  SOURCE_PLAYER_ID   VARCHAR(255)   NOT NULL  COMMENT 'Provider-side id, as in CORE.PLAYER_IDENTITIES.',
  SOURCE_NAME        VARCHAR                  COMMENT 'Provider name, for the reviewer.',
  SOURCE_BIRTH_DATE  DATE,
  SQUAD_NAME         VARCHAR,
  COMPETITION        VARCHAR,
  HAS_MATCH_STATS    BOOLEAN,
  REASON             VARCHAR        NOT NULL  COMMENT 'Why it is held, e.g. "placeholder name", "same name, existing player has no DOB".',
  POSSIBLE_MATCHES   VARCHAR                  COMMENT 'Existing CAFC players it may be, for the reviewer.',
  STATUS             VARCHAR(20)    NOT NULL  DEFAULT 'HELD' COMMENT 'HELD | IGNORED | RELEASED | RESOLVED',
  CREATED_BY         VARCHAR        NOT NULL  DEFAULT CURRENT_USER(),
  CREATED_AT         TIMESTAMP_NTZ  NOT NULL  DEFAULT CURRENT_TIMESTAMP(),
  RESOLVED_AT        TIMESTAMP_NTZ,
  RESOLUTION_NOTE    VARCHAR,
  CONSTRAINT PK_PLAYER_IDENTITY_HOLDS PRIMARY KEY (SOURCE_SYSTEM, SOURCE_PLAYER_ID)
)
COMMENT = 'External players held back from the identity matcher pending human review.';
