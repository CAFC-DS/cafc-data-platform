# FMDB pipeline into Snowflake: design

Date: 2026-12-10. Status: approved by the user on 2026-12-10.
Related: [Reep crosswalk design](2026-12-10-reep-crosswalk-design.md) (an extra linking route this pipeline uses).

## Why

FMDB Pro (`api.fmdb.pro`) is the Football Manager research database behind a
paid API. Access was verified on 27 Nov 2026: the key works on all 20 GET
endpoints. Nothing loads it yet.

The user wants:

- **Wages, GBE status, contracts and similar "can we sign him" facts** for players.
  The recruitment app already stores scout-typed current and expected wages,
  contract expiry and Transfermarkt links on recommendations; FMDB has these
  for most players.
- **Club and manager data** (finances, wage history, ambitions, staff, coaching
  ratings, career history).
- **Trends and patterns over time** ("very very cool"): wage rises, contract
  extensions, GBE status changes, CA/PA movement, managers moving clubs.

Pipeline first. How the app shows it is a later piece of work.

## Goals

- Every men's player, person (staff), club and club competition in FMDB lands in
  Snowflake weekly, whole, in a new `CAFC_DB.FMDB_RAW` schema.
- A new raw version is stored only when a record actually changes, so the full
  change history is kept at a fraction of the cost of weekly copies.
- FMDB players are linked to existing CAFC player ids, exactly where possible.
- dbt staging exposes typed, current views and change histories for wages,
  contracts, GBE/ESC, estimated values, CA/PA, injuries, clubs and staff.
- Runs on Railway on a schedule, logged to `CORE.INGESTION_RUNS`, like `impect-sync`.

## Non-goals

- App screens or API endpoints for FMDB data (next piece of work).
- Changing data-scoring to use FMDB.
- Minting CAFC player ids from FMDB.
- A CAFC id for coaches or clubs. Clubs and staff are linked in dbt only.
- Player photos and club badges: FMDB has neither (only a numeric `genericLogoId`), and Reep has no images.

## Anti-goals

- Minting hundreds of thousands of CAFC players from FMDB's 462k men.
- Automatic merges of CORE players.
- Women's competitions or players entering the platform.
- An empty or truncated API answer overwriting or "retiring" existing data.
- The FMDB key in the repo, logs, `INGESTION_RUNS` notes or error messages.

## Constraints

- Snowflake `CAFC_DB`. Raw history is never dropped or truncated.
- Rate limit about 1.3 requests per second per endpoint (HTTP 429 above it).
- Auth header `x-api-key`; key in Railway as `FMDB_API_KEY` (locally in
  `~/Desktop/data_scoring/.env`).
- Railway services run as `DEV_ROLE`, which owns CORE and the raw schemas.
- Ask the user before production DDL, Railway changes or grants.

## What FMDB has (measured 2026-12-10)

| Endpoint | Rows | Men / filter | Notes |
|---|---|---|---|
| `players` | 508,457 | 461,781 men (`sex=Male`) | 113 top-level fields; ~53 KB for a Championship player, much less lower down. `clubContracts` and `moves` are the biggest parts. |
| `persons` | 179,066 | by club `gameType` (see Women) | Managers, coaches, scouts, directors. ~39 KB. Wages, contracts, coaching ratings, tactics, career history, coach GBE. |
| `clubs` | 76,552 | `gameType` | Finances, wage history, ambitions, affiliations, rivals, facilities, `externalIds.hudlWyscoutId`. |
| `clubsCompetitions` | small | `gameType` | Tier, GBE band, reputation, rules. |
| `playerAppearances` | 1,130,317 | list endpoint, `season` and `updated` filters | One row per player, season and competition: apps, minutes, goals, plus per-match list. Paged like `players`, not fetched per player. |
| `historicalValues` | ~504,000 | list endpoint, `updated` filter | One row per player: FMDB's own dated CA/PA history (back to 2011 for some). Paged, not per player; `updatedMajorThan=<epoch ms>` returned 7,949 rows for the last week. |
| `nationsCompetitions` | 208 | `gameType` | International competitions. |
| `nationPlayerAppearances` | 460 | `gameType` | Caps per nation and period, with a `players` list (apps, minutes, goals, CA/PA). |
| `officials` | 6,964 | via their competitions | Referees: category, FIFA/continental status, ratings, competitions. |
| `stadiums` | 51,512 | none | Capacity, location, pitch, ownership. |
| `formations` | 72 | none | Formation definitions used by persons' preferred formations. |
| `coverage` | 460 | `gameType` | Counts of competitions, clubs, players, persons per nation. |
| `nations`, `countries`, `regions`, `continents` | small | | Reference data. |
| `status`, `openapi` | 1 each | | API health/version, and the API's own spec (1.2 MB). |
| `kit/{key}.svg` | ~16 images per club | via clubs | SVG of a kit's shirt, shorts or socks. URLs sit in `clubs.kits` / nations' `kits`; ~5 kits per club. Colours are also plain fields on the club. |

Player fields the user named, all present: `currentWage` (+min/max, in GBP/EUR/USD),
`permanentClubContract` / `loanClubContract` (`dateTo`, `yearsLeft`, clauses),
`gbe` (status, exemption reason, points breakdown, accuracy), `esc`, `tags`
(`gbeEligible`, `lessthan6MonthsContract`, …), `estimatedPlayerValues`
(guideline wage, asking price), `currentAbility` / `potentialAbility`,
`injuries`, `availabilityIntelligence`, `homegrownStatus`, `externalIds.hudlWyscoutId`.

**Incremental pulls don't help for players.** `updated` (epoch ms) was bumped on
~98% of players and ~94% of appearances in the week to 10 Dec. Only
`historicalValues` is genuinely incremental (~8k changes a week). So players,
persons and clubs are pulled in full each week and compared in Snowflake.

## Approaches considered

**Where it runs**

- **A. A new `fmdb-sync` Railway service, staged like `impect-sync` (chosen).**
  Own image, own key, own rate limit, own schedule. Copies the proven pieces
  (stage runs in `INGESTION_RUNS` with a uuid token, key-in-env Snowflake auth,
  dbt in the same image with a generated profile).
- B. Add FMDB stages to `impect-sync`. Rejected: that run already has a 240-minute
  budget; one failure would hold up the other; different API and key.
- C. Pull from inside Snowflake (external access function). Rejected: needs a new
  external access integration and grants, and has no precedent here.

**How raw history is kept** (user asked for trends; my pick, user agreed "what do you think?")

- **A. Store a new version only when a record changes (chosen).** Weekly full pull,
  hash each record (ignoring fields that change by themselves, below), append only
  records whose hash differs from the latest stored version. Plus a narrow
  per-run "seen" table so disappearances are visible.
- B. Full weekly copy. Simplest, but ~460k large records a week appended forever.
- C. Latest only. Breaks "raw is never dropped" and loses the trends.

**How players link to CAFC ids**

- **A. Link-only rows in `CORE.PLAYER_IDENTITIES` with `SOURCE_SYSTEM='FMDB'` (chosen).**
  Same table every other source uses, so overrides, the ambiguous-candidates
  queue and downstream joins work unchanged. Never mints.
- B. A dbt-only bridge like SkillCorner's. No review queue, no overrides, and a
  second linking mechanism to maintain. Used for clubs and staff only.

## Design

### Service `fmdb-sync`

New `Dockerfile.fmdb` (same base and dbt pins as `Dockerfile.impect`), new
module `python/extract/fmdb/`, entrypoint `railway_sync.py`. Cron weekly,
**Monday 06:00 UTC** (clear of `impect-sync` Sun/Wed/Thu 07:00 and SkillCorner, and after Reep publishes; its last release was generated Monday ~04:36 UTC).
Variables: `SNOWFLAKE_*` (PEM key in `SNOWFLAKE_PRIVATE_KEY`), `FMDB_API_KEY`,
optional `FMDB_*` settings. `SNOWFLAKE_QUERY_TAG` `project=cafc-data-platform;job=fmdb-sync`.

Stages, in order. Each opens and closes its own `INGESTION_RUNS` row
(`SOURCE_SYSTEM='FMDB'`, `TRIGGERED_BY='fmdb-sync:<stage>'`, id found by a uuid
token in `NOTES`, never `MAX(RUN_ID)`):

1. `reep`: run the Reep loader (`python.extract.reep.load.run`, built first under
   its own plan). A failure here doesn't stop later stages; linking just skips the
   Reep route that week.
1b. `photos`: Wikimedia photo references for CAFC players
   (`python.extract.wikimedia.photos.run`, specified in the Reep design). Failure
   gates nothing.
2. `reference`: `status` and `openapi` (stored in `API_SPECS` when its hash
   changes, so API changes are visible), `coverage`, `continents`, `regions`,
   `countries`, `nations`, `nationsCompetitions`, `nationPlayerAppearances`,
   `clubsCompetitions` (men's game types only), `formations`, `stadiums`,
   `officials` (minus those who only officiate women's competitions).
3. `clubs`: all men's clubs.
3b. `kits`: kit SVGs (below).
4. `persons`: all persons, minus staff of women's clubs (see Women).
5. `players`: all men (`sex=Male`). The big one.
6. `history`: `historicalValues` updated since the stored watermark (minus a
   1-day overlap); first run pulls everything.
7. `appearances`: `playerAppearances` for the current and previous season
   weekly; full history once on the first run (`--full`).
8. `identity`: link new FMDB players to CAFC ids (below).
9. `dbt`: `dbt build --target prod --select source:fmdb+ source:reep+ source:wikimedia+`.

`--stages`, `--dry-run` and `--full` work as in `impect-sync`. A gate: if
`players` fails, `identity` is skipped; `dbt` still runs if any load stage
committed. Exit 1 if any stage failed.

### Fetching

- One client with the `x-api-key` header, a token bucket at 1.2 requests/s,
  and retry with backoff on 429/5xx/timeouts. The key is redacted from every
  exception and log line (as SkillCorner's `redact`).
- Full pulls use `continuation=true` paging. Pages are written to Snowflake as
  they arrive, never held whole in memory: each page goes to an NDJSON.gz file,
  `PUT` to the internal stage `@FMDB_RAW.LANDING`, then `COPY INTO` a transient
  landing table `FMDB_RAW._LANDING_<ENTITY>` keyed by the run's `LOAD_ID`.
  (Builder's call: if continuation pages prove too large for Railway memory,
  fall back to `page` + `pageSize=500`, ~1,000 requests for players at ~13 min.)
- Sanity guard before anything is committed: if a full pull returns fewer than
  `FMDB_MIN_ROW_RATIO` (default 0.9) of last successful run's row count, the
  stage fails and writes nothing to the versioned tables. An empty answer never
  deletes or "retires" anything.

### Raw layout: `CAFC_DB.FMDB_RAW`

Every record stored verbatim in `RECORD VARIANT`, so FMDB adding or renaming
fields never breaks a load; dbt types them.

Versioned entity tables, one per entity: `PLAYERS`, `PERSONS`, `CLUBS`,
`CLUB_COMPETITIONS`, `NATION_COMPETITIONS`, `NATION_PLAYER_APPEARANCES`,
`OFFICIALS`, `STADIUMS`, `FORMATIONS`, `COVERAGE`, `NATIONS`, `COUNTRIES`,
`REGIONS`, `CONTINENTS`:

| Column | Type | Meaning |
|---|---|---|
| `FMDB_ID` | VARCHAR | FMDB `id` |
| `RECORD_HASH` | VARCHAR | SHA-256 of the record with volatile fields removed |
| `RECORD` | VARIANT | full record as returned |
| `FMDB_UPDATED_AT` | TIMESTAMP_NTZ | FMDB `updated` |
| `LOAD_ID` | VARCHAR | uuid of the pull |
| `INGESTION_RUN_ID` | NUMBER | `INGESTION_RUNS.RUN_ID` |
| `API_VERSION` | VARCHAR | from `status.apiVersion` |
| `LOADED_AT` | TIMESTAMP_NTZ | default now |

A row is appended only when `(FMDB_ID, RECORD_HASH)` differs from that id's
latest stored row. Nothing is updated or deleted.

`SEEN` (one narrow table for all entities): `LOAD_ID`, `ENTITY`, `FMDB_ID`,
`RECORD_HASH`. One row per record per full pull, so "present on date X" and
"disappeared after run Y" can be answered, and any week can be rebuilt by
joining to the version tables. ~700k narrow rows a week.

`HISTORICAL_VALUES`: same versioned shape (id = `players_<id>`); the record's
`values` map is FMDB's own dated CA/PA history.

`PLAYER_APPEARANCES`: same versioned shape, id = FMDB's appearance id
(`<player>-<season/competition>`).

`API_SPECS`: `SPEC_HASH`, `API_VERSION`, `SPEC` (VARIANT), `LOADED_AT`; a row only when the spec changes.

`KITS`: `KIT_KEY` (the encrypted key in the URL), `PART` (shirt/shorts/socks),
`OWNER_TYPE` (club/nation), `OWNER_FMDB_ID`, `SVG` (VARCHAR), `LOAD_ID`,
`LOADED_AT`. A key is fetched once; keys are content hashes, so a changed kit is
a new key and the old image stays.

**Kit images (my call).** All men's clubs would be ~1M SVGs, ~10 days at the
rate limit. So the `kits` stage fetches only keys not yet in `KITS`, for clubs
linked to our squads (`int_fmdb__club_squad_bridge`) and all nations, newest kit
year first, capped at `FMDB_KITS_MAX_PER_RUN` (default 3,000, ~45 min). The backlog
clears over a few weeks. Kit colours for every club come with the club record.

`LOADS`: one row per entity pull: `LOAD_ID`, `ENTITY`, `INGESTION_RUN_ID`,
`ROWS_FETCHED`, `ROWS_NEW_VERSION`, `WATERMARK` (history only), `STARTED_AT`,
`FINISHED_AT`, `STATUS`. Drives the row-ratio guard and the history watermark.

**Volatile fields** left out of the hash, so a record doesn't "change" every week
by itself (builder confirms the list against two consecutive pulls): `updated`,
`age`, every `yearsLeft` / `yearsLeftReadable`, currency conversion fields
(`amountEUR`, `amountUSD`, `conversionRate`, `rateFromDifferentYear`) inside any
money object, and kit/image URLs. These stay in `RECORD`; only the hash ignores them.

**Commit pattern** (copied from IMPECT): connections are autocommit; the landing
`COPY` and any temp tables run before `BEGIN`; then inside one explicit
`BEGIN … COMMIT` per entity: insert new versions
(`INSERT … SELECT … FROM _LANDING WHERE hash differs from latest`), insert `SEEN`
rows, update the `LOADS` row. Landing rows for the `LOAD_ID` are cleared after
commit (landing is scratch, not raw history).

**Women** (the rule excludes women's competitions, not women):
- Players: `sex=Male`. For players, sex and competition coincide.
- Clubs and competitions: `gameTypeNot=Female` (clubs measured: 70,131 `Male`, 6,417 `Female`, 6 blank).
- Persons: **not** filtered by sex. FMDB has 2,252 women on staff at men's
  clubs (physios, directors, doctors, coaches) and 4,730 men at women's clubs
  (measured 2026-12-10). All persons are fetched; at landing, persons whose
  `basedClub` is a `Female` club (from the `clubs` stage, which runs first) are
  dropped. Persons with no club are kept in raw; staging shows them only if their
  latest `history` club is a men's club.
- `nationsCompetitions`, `nationPlayerAppearances`, `coverage`: `gameTypeNot=Female`.
- Officials: fetched unfiltered; at landing, officials whose `clubCompetitions`
  are all women's competitions are dropped (officials with none listed are kept).
- Stadiums, formations: no gender.
- Staging filters again via `include_womens_competitions`.

**Size**: the first players load is roughly 460k records at well under the 53 KB
Championship figure on average. VARIANT compresses several-fold. Weekly growth
depends on how many records really change; the first two runs measure it and
the numbers go in the runbook.

### Identity linking

New `python/identity/fmdb_linker.py`, called by the `identity` stage. It never
mints and never updates an existing identity row.

For each men's FMDB player not yet in `PLAYER_IDENTITIES` (`SOURCE_SYSTEM='FMDB'`):

1. **Override** in `PLAYER_IDENTITY_OVERRIDES` wins.
2. **Wyscout direct**: FMDB `externalIds.hudlWyscoutId` = `IMPECT_RAW.PLAYERS.WYSCOUT_ID`,
   whose IMPECT id is linked to exactly one CAFC id. (65,915 links measured.)
3. **Via Reep**: FMDB Wyscout id → Reep player → IMPECT id → exactly one CAFC id.
   (+15,045 measured.) Uses the latest loaded Reep release if it is under 60 days
   old; Reep's "weekly" release was 17 days old on 10 Dec, so a tight limit would
   silently drop this route.
4. **Name + date of birth**: normalised common name and DOB against
   `CORE.PLAYERS`, exactly one match, using `matcher.normalize_name`. (+9,032 measured.)
5. Several candidates at any step → rows in `PLAYER_IDENTITY_CANDIDATES`, no link.
   Where route 2 and route 3 disagree (23 today), route 2 wins and the
   disagreement is queued as a candidate for review.
6. No match → nothing. Most of the ~370k unlinked men are below tier 4 or in
   leagues we don't cover; they link on a later run once IMPECT brings them in.

Written rows follow the existing matcher's convention for a link to an existing
player: `SOURCE_PLAYER_ID` = FMDB id, `SOURCE_NAME`, `SOURCE_BIRTH_DATE`,
`SOURCE_CONTEXT` = method (`wyscout`, `reep`, `name_dob`, `override`; the column
exists in production, checked 2026-12-10), `MATCH_CONFIDENCE` on the existing
0–100 scale: 100 / 95 / 80 (override 100), `IS_PRIMARY` **false** (the player's
primary row stays its IMPECT/MANUAL row). All inside one transaction tied to the
stage's run id.

Consumers checked (2026-12-10): `core_player_id_resolutions` and
`core_fixture_id_resolutions` partition by `source_system`; `players_base` and
the app's `canonical_players.identities` filter `source_system = 'IMPECT'`. So
FMDB rows don't change any existing player's resolved id. The builder re-greps
for `PLAYER_IDENTITIES` readers before the first apply.

Guard: if a run would add more than `FMDB_IDENTITY_MAX_NEW_LINKS` (default 2,000)
links, it writes the dry-run counts and skips the apply. The first run (~90k)
is applied by hand after a person reviews the dry-run report, and **only after a
Reep release is loaded**: links are never revisited, so applying without Reep
would fix ~15k players on the weaker name + DOB route for good. (My call.)

Clubs and staff are linked in dbt only (non-goal: CORE ids for them):
`int_fmdb__club_squad_bridge` matches FMDB club Wyscout id to
`IMPECT_RAW.SQUADS.WYSCOUT_ID` (then `core_squads`); `int_fmdb__person_coach_bridge`
matches FMDB persons to `IMPECT_RAW.COACHES` on name + DOB, one-to-one only.

### dbt

New `dbt/models/staging/fmdb/` (`+schema: FMDB_RAW_STAGING`, views), `_sources.yml`
over `FMDB_RAW`:

- `stg_fmdb__player_versions`: one row per stored version, with `valid_from`
  (`LOADED_AT`) and `valid_to` (next version's `LOADED_AT`), typed key fields.
  This is what trend questions use.
- `stg_fmdb__players`: latest version per player, typed: names, DOB, nationality,
  clubs, position, CA/PA, foot, height, wage (GBP + min/max), contract dates,
  GBE/ESC status, tags, estimated values, homegrown, Wyscout id.
- `stg_fmdb__player_contracts`, `stg_fmdb__player_injuries`,
  `stg_fmdb__player_moves`: flattened arrays from the latest version.
- `stg_fmdb__player_ca_pa_history`: `HISTORICAL_VALUES.values` flattened to
  (player, date, CA, PA).
- `stg_fmdb__player_appearances`.
- `stg_fmdb__clubs`, `stg_fmdb__club_finances`, `stg_fmdb__club_wage_history`,
  `stg_fmdb__club_competitions`, `stg_fmdb__club_kits` (kit colours and image
  keys, joined to `KITS` where fetched).
- `stg_fmdb__nation_competitions`, `stg_fmdb__nation_player_appearances`
  (flattened to nation, period, player), `stg_fmdb__officials`,
  `stg_fmdb__stadiums`, `stg_fmdb__formations`, `stg_fmdb__coverage`.
- `stg_fmdb__persons` (job, wage, contract, qualification, coach GBE, coaching
  ratings) and `stg_fmdb__person_history`.
- `int_fmdb__player_cafc`: FMDB player → CAFC player id from `PLAYER_IDENTITIES`.
- The two bridges above.

Tests: unique `(fmdb_id, valid_from)` on versions, unique id on latest views,
not-null keys, `int_fmdb__player_cafc` one FMDB id per CAFC id (warn).
CORE and APP_COMPAT models that use FMDB come with the app work, not here.

### Logging and failure

Every stage writes its `INGESTION_RUNS` row; notes carry row counts, new-version
counts and dbt test failures (never the key). Exit 1 if any stage failed, so
Railway shows the run red. dbt test failures alone don't fail the run unless a
model failed or was skipped (as `impect-sync`).

## Order of work (my call)

The Reep crosswalk is built and its first release loaded before `fmdb-sync`'s
`identity` stage is applied. The FMDB load stages and dbt models can be built in
parallel with Reep; only the linker's Reep route and the first apply wait.

## Left to the builder

- Exact volatile-field list (confirm with two pulls a few days apart).
- Continuation vs page paging, by Railway memory.
- Railway memory/CPU size for the service.
- `PLAYER_APPEARANCES` season window wording (FMDB uses `2024/2025` style).
- Grants: new schemas are owned by `DEV_ROLE`; app read grants come with the app work.
