# fmdb-sync runbook

Weekly Railway job (`Dockerfile.fmdb`, cron `0 6 * * 1`, Monday 06:00 UTC). It loads
FMDB Pro, the Reep crosswalk and Wikimedia player photos into `CAFC_DB`, links FMDB
players to existing CAFC players (it never creates players), then builds the FMDB,
Reep and photo dbt models.

Design: `docs/superpowers/specs/2026-12-10-fmdb-pipeline-design.md` and
`docs/superpowers/specs/2026-12-10-reep-crosswalk-design.md`.

## Stages

Run in this order. Each opens its own row in `CAFC_DB.CORE.INGESTION_RUNS`
(`SOURCE_SYSTEM` `FMDB`, or `REEP` / `WIKIMEDIA` for those two stages) and closes it
`SUCCESS`, `FAILED`, `APPLIED` or `SKIPPED_GUARD`.

| Stage | What it does | If it fails |
|---|---|---|
| `reep` | Latest Reep release into `REEP_RAW` | Nothing else is skipped |
| `photos` | Wikidata/Commons photo references into `WIKIMEDIA_RAW` | Nothing else is skipped |
| `reference` | API version + OpenAPI spec (`API_SPECS`), then coverage, continents, regions, countries, nations, nation competitions, nation player appearances, club competitions, formations, stadiums, officials | Its other entities still load |
| `clubs` | Men's clubs | — |
| `kits` | Kit SVGs not yet in `KITS`, for squad-linked clubs and all nations, newest first, capped | Nothing else is skipped |
| `persons` | Coaches and staff; staff of clubs FMDB tags women's are dropped | — |
| `players` | Men's players | `identity` is skipped |
| `history` | Historical values (CA/PA, value), incremental from the last watermark | — |
| `appearances` | Player appearances for the current and previous season | — |
| `identity` | Link-only FMDB → CAFC player links | — |
| `dbt` | `dbt build --select source:fmdb+ source:reep+ source:wikimedia+` with `reep_enabled` and `fmdb_enabled` on | Runs only if some load stage committed |

The job exits 1 if any stage ended `FAILED`. `SKIPPED_GUARD` counts as OK, but read
the notes.

**Women's football is excluded.** Clubs, competitions and nation tables are pulled
with `gameTypeNot=Female` and players with `sex=Male`. Persons and officials have no
club-gender filter in the API, so the loader fetches the ids FMDB itself tags
`gameType=Female` (about 6,400 clubs and 400 competitions) and drops:
- staff whose club is one of those clubs;
- officials whose every listed competition is a women's competition.

People with no club are kept.

**Guards.**
- A full pull that returns 0 rows, or fewer than `FMDB_MIN_ROW_RATIO` (0.9) of the
  last successful pull, is not committed. It is logged in `LOADS` with status
  `GUARD_FAILED`.
- Persons and officials refuse to commit without the list of women's ids.
- The identity stage skips (`SKIPPED_GUARD`) if a run would add more than
  `FMDB_IDENTITY_MAX_NEW_LINKS` links.

## Variables

| Variable | Default | Notes |
|---|---|---|
| `FMDB_API_KEY` | — | Required. Never logged; run notes are redacted. |
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE` | — | Same as impect-sync. The role is `DEV_ROLE`. |
| `SNOWFLAKE_PRIVATE_KEY` | — | PEM text, newlines escaped as `\n`. |
| `FMDB_RAW_SCHEMA` | `FMDB_RAW` | Set to `FMDB_RAW_DEV_HUMARJI` for a rehearsal. |
| `FMDB_KITS_MAX_PER_RUN` | `3000` | About 45 minutes at the API rate limit. |
| `FMDB_MIN_ROW_RATIO` | `0.9` | Row guard for full pulls. |
| `FMDB_IDENTITY_MAX_NEW_LINKS` | `2000` | New-link guard for the weekly run. |
| `FMDB_STAGING_SCHEMA` | `FMDB_RAW_STAGING` | Where `kits` looks for `INT_FMDB__CLUB_SQUAD_BRIDGE`. |
| `REEP_STAGING_SCHEMA` | `REEP_RAW_STAGING` | Where the linker reads `INT_REEP__PLAYER_PROVIDER_IDS`. |

## Running by hand

On Railway, use a one-off command. Locally, run from the repo root.

1. Load the environment:
   ```bash
   set -a; . python/extract/impect/.env; set +a
   ```
2. Point at the key file, using its absolute path:
   ```bash
   export SNOWFLAKE_PRIVATE_KEY_PATH=$PWD/python/extract/impect/keys/rsa_key_unencrypted.pem
   ```
3. Run the stages you want:
   ```bash
   python -m python.extract.fmdb.railway_sync --stages players
   ```

Other flags:
- `--stages a,b` takes any subset, in any order. They still run in stage order.
- `--dry-run` counts rows through the API and writes nothing: no run rows and no dbt.
- `--full` pulls all history. `history` ignores its watermark and `appearances` pulls
  every season in one call. Use it for the first load or a rebuild.

Linker only, as a dry run:
```bash
python -m python.identity.fmdb_linker
```
Add `--apply` to write, and `--force` to bypass the new-link guard (first apply only).

## First run (production)

Each of steps 1, 2, 5 and 6 needs the data owner's OK before it is run.

1. Apply `snowflake/ddl/20261210_fmdb_raw.sql` as `DEV_ROLE`. Check with
   `SHOW TABLES IN SCHEMA CAFC_DB.FMDB_RAW`.
2. Run the first load locally (or as a one-off on Railway):
   ```bash
   python -m python.extract.fmdb.railway_sync --stages reference,clubs,kits,persons,players,history,appearances --full
   ```
3. Confirm a Reep release is loaded:
   `select max(RELEASE_STAMP) from CAFC_DB.REEP_RAW.RELEASES where STATUS='LOADED'`.
4. Run the linker as a dry run. Review the counts and a sample of `NAME_DOB` links.
5. First apply: `python -m python.identity.fmdb_linker --apply --force`. Check with
   `select SOURCE_CONTEXT, count(*) from CAFC_DB.CORE.PLAYER_IDENTITIES where SOURCE_SYSTEM='FMDB' group by 1`.
6. Create the Railway service `fmdb-sync` from `Dockerfile.fmdb`, with the variables
   above and cron `0 6 * * 1`.
7. Watch the first scheduled run:
   - every stage is `SUCCESS` in `INGESTION_RUNS`;
   - `ROWS_NEW_VERSION` is in line with the rehearsal;
   - dbt tests are green.

## Reading the raw tables

Every versioned table (`PLAYERS`, `CLUBS`, …) is append-only. A new row is written
only when the record's hash changes. The latest version of an id is the row with the
greatest `LOADED_AT`.

- **`LOADS`**: one row per entity pull. Columns:
  - `ROWS_FETCHED`: rows from the API;
  - `ROWS_NEW_VERSION`: changed or new records;
  - `WATERMARK`: epoch milliseconds, for history;
  - `STATUS`: `SUCCESS` or `GUARD_FAILED`.

  Last week's pulls:
  ```sql
  select ENTITY, STATUS, ROWS_FETCHED, ROWS_NEW_VERSION, FINISHED_AT
  from CAFC_DB.FMDB_RAW.LOADS
  where FINISHED_AT > dateadd(day, -8, current_timestamp())
  order by FINISHED_AT;
  ```
- **`SEEN`**: one row per id per full pull. Ids that were in last week's `SEEN` but are
  missing from this week's have left FMDB. History is never deleted.
- **`KITS`**: one row per kit SVG key. A key is a content hash, so it is fetched once.
- **`API_SPECS`**: a new row only when the OpenAPI spec changes. Diff the last two rows
  to see API changes.

## Reviewing identity candidates

Ambiguous matches, and the cases where the Wyscout and Reep routes disagree, are
queued with `STATUS='PENDING'` here:

```sql
select * from CAFC_DB.CORE.PLAYER_IDENTITY_CANDIDATES
where SOURCE_SYSTEM = 'FMDB' and STATUS = 'PENDING'
order by SOURCE_PLAYER_ID;
```

To resolve one:
1. Insert the right `(SOURCE_SYSTEM='FMDB', SOURCE_PLAYER_ID, CAFC_PLAYER_ID)` into
   `CAFC_DB.CORE.PLAYER_IDENTITY_OVERRIDES`.
2. Set the candidate rows to `RESOLVED` or `REJECTED`.

The next run links the override. FMDB links are `IS_PRIMARY = FALSE` and are never
updated by the job. Player merges stay manual (`python/identity/merge.py`).

## Measured numbers

From the dev rehearsal: a first full load into `CAFC_DB.FMDB_RAW_DEV_HUMARJI`,
2026-12-17 and 2026-12-18, run from a laptop, warehouse `DEVELOPMENT_WH`. Memory was
not measured. Table size is Snowflake's compressed bytes.

| Entity | Fetched | Stored (new versions) | Run time | Table size |
|---|---|---|---|---|
| continents / regions / countries | 7 / 28 / 230 | same | 8–10 s each | < 0.1 MB |
| nations | 460 | 460 | 16 s | 1.0 MB |
| club_competitions | 3,058 | 3,058 | 55 s | 7.5 MB |
| nation_competitions | 130 | 130 | 7 s | < 0.1 MB |
| nation_player_appearances | 230 | 230 | 9 s | 0.2 MB |
| coverage | 230 | 230 | 9 s | 0.1 MB |
| officials | 6,961 | 6,784 | 24 s | 1.1 MB |
| stadiums | 51,510 | 51,510 | 72 s | 4.6 MB |
| formations | 72 | 72 | 7 s | < 0.1 MB |
| clubs | 70,058 | 70,058 | 5.6 min | 48.6 MB |
| persons | 134,231 | 130,061 | 27 min | 111.3 MB |
| players | 453,618 | 453,618 | 2 h 10 min | 673.4 MB |
| historical_values (full) | 490,970 | 453,559 | 9.3 min | 133.4 MB |
| player_appearances (full) | 1,153,117 | 1,056,970 | 22 min | 287.7 MB |
| kits (one run, cap 3,000) | 3,000 | 2,888 | 44 min | — |

The first full load takes about 3 h 40 min of API time, plus kits. `SEEN` reached
716,476 rows (45.7 MB).

**Women's records dropped before landing:**
- officials: 177;
- persons: 4,170;
- historical_values: 37,411;
- player_appearances: 94,363.

`players` asks the API for men only, so it drops nothing. The 37,411 dropped history
records match the 37,411 women's players in the API.

**Kits.** 112 of 3,000 returned no SVG (FMDB's "No shirt svg available") and were
skipped. At about 0.9 s a kit, the 3,000 cap takes about 45 minutes, so allow for it
in the service's run time.

**dbt.** `dbt build --target dev --select tag:fmdb --vars '{fmdb_enabled: true}'`:
23 views and 44 tests, all passed, in 63 s.

**Identity linker, dry run** (FMDB dev data against production `CORE`, nothing
written):

| Outcome | Players |
|---|---|
| Wyscout id | 66,388 |
| Name + date of birth | 23,674 |
| Reep | 0 (no Reep release in production yet, so the route was skipped) |
| Ambiguous (queued) | 139 |
| Unmatched | 363,417 |

- The 90,062 links point at 90,062 different CAFC players: 66% of the 136,127 in
  `CORE.PLAYERS`.
- A spot check of 12 name + date-of-birth links and 5 Wyscout links found all 17
  correct.
- Ambiguous breakdown:
  - 90 are several FMDB players resolving to one CAFC player;
  - 27 are a Wyscout id held by several CAFC players;
  - 22 are a name + date of birth matching several CAFC players.
- The first apply is far over the 2,000 new-link guard, so it needs `--force`, as
  planned.

**Left over.** An interrupted players pull left 44,555 rows (250.6 MB) in `_LANDING`
under a dead `LOAD_ID`. Reads ignore them; the sweep for them is still deferred.

