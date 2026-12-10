# Reep football ID crosswalk into Snowflake: design

Date: 2026-12-10. Status: approved by the user on 2026-12-10.
Related: [FMDB pipeline design](2026-12-10-fmdb-pipeline-design.md) (first consumer).

## Why

Reep (`reep.football`) is a free, public football identity register. It gives
each player, coach, team, competition and match one Reep id and lists that
entity's id in each data provider (Wyscout, Transfermarkt, IMPECT, SkillCorner,
Opta, StatsBomb, Capology, SofaScore and ~25 more). It is published weekly under
CC0 as a bulk download; no key is needed.

We link sources today by Wyscout id where IMPECT has one, by name + date of
birth, or by one-to-one name matching (SkillCorner). Reep gives exact ids for
most of our players. Measured against release `2026-11-23.1`:

- Of 121,641 IMPECT men linked to CAFC ids, **98,658 are in Reep**; **97,409**
  of those have a Transfermarkt id and **90,150** a SkillCorner id.
- For FMDB men, Reep adds **15,045 exact links** on top of 65,915 direct Wyscout
  links, cutting the name + DOB fallback from ~21k to ~9k. It disagrees with a
  direct Wyscout link in only 23 cases.
- It has 26.5k coaches and 25.5k men's teams, for linking staff and clubs later.

The user asked for this as its own plan and board card.

## Goals

- Each weekly Reep release lands in a new `CAFC_DB.REEP_RAW` schema, men's and
  unknown-gender entities only, with change history and nothing ever deleted.
- dbt staging gives a per-entity lookup across providers, and a CAFC player →
  provider id table (IMPECT, Wyscout, Transfermarkt, SkillCorner, Opta, …).
- The FMDB linker uses it as its second linking route.
- Free player photos: for CAFC players with a Wikidata id (via Reep), the Wikimedia
  Commons photo file, photographer and licence are stored weekly, so the app can
  show a face with the right credit. (Added 2026-12-10 at the user's request.)

## Non-goals

- Changing the SkillCorner bridge (`int_skillcorner__player_bridge`, on open
  PRs #21/#22) to use Reep. Follow-up once both are merged.
- Filling the app's Transfermarkt link field. Follows with the app work.
- Writing Reep links into `CORE.PLAYER_IDENTITIES` as their own source system.
- The paid Reep API (`reep.football/api/v1`); the bulk download is enough.
- Match crosswalks (1.5M match rows) beyond landing them in raw.
- Caching image files in Snowflake or the app; that comes with the app work.
  This work stores file names, URLs and credits only.
- Paid photo sources (Wyscout, Sportmonks, agencies).

## Anti-goals

- Reep ever overriding an existing CAFC identity. It only fills gaps, and
  disagreements go to review.
- Women's entities entering the platform.
- A failed or partial download replacing good data.

## Constraints

- Raw history is never dropped. Releases are immutable and stamped (e.g. `2026-11-23.1`).
- CC0: no licence constraint on our use. Citation requested, not required:
  "Reep, the football identity register (reep.football)" + release stamp, put in
  the dbt source description. CC0 doesn't grant rights in third-party material;
  we store only ids and names.
- Files: `bridges` (reep_id, provider, namespace, external_id, entity_type; 11.2M
  rows, 178 MB gz), `entities` (reep_id, entity_type, canonical_name, gender,
  country; 2.06M rows, 50 MB gz), `redirects` (from_id, to_id; merged ids),
  `provider_aliases`, `overlay_links`, `overlay_aliases` (Wikidata). Each has a
  sha256 in the release manifest.
- Gender values on entities: `men`, `women`, blank (most matches, coaches, stages).

## Approaches considered

**Where it runs**

- **A. Own module `python/extract/reep/`, run as the first stage of `fmdb-sync` (chosen).**
  One weekly reference-data service; FMDB linking gets a fresh crosswalk the same
  run; the module also runs alone from the command line. Reep is built first; until
  `fmdb-sync` is live it is run by hand, and its freshness test is warn-only. This
  plan has no Railway work; the FMDB plan wires the stage in. (My call.)
- B. Its own Railway cron service. Cleaner separation, but one more service for
  a five-minute job.
- C. A stage in `impect-sync`. Rejected: that run is already long and runs 3×
  a week; the release is weekly.

**How history is kept**

- **A. Change-only rows (chosen).** Each distinct bridge row is stored once with
  the release it first appeared in; a removal row is written when it disappears.
  A release table records every stamp loaded. ~11M rows once, then small weekly deltas.
- B. Append every release whole. ~11M rows a week, forever, mostly identical.
- C. Replace each week. Breaks "raw is never dropped".

## Design

### Loader: `python/extract/reep/`

`load.py` with `run(stamp=None, dry_run=False, run_id=None)`, called by the
`reep` stage of `fmdb-sync` or `python -m python.extract.reep.load`:

1. GET `https://data.reep.football/releases/latest.json` → `release.key` →
   `release.json` → file list. If the stamp is already in `REEP_RAW.RELEASES`
   with status `LOADED`, stop (nothing to do). Only the latest release is loaded:
   Reep publishes no list of past stamps, so a missed week simply folds into the
   next load, and `FIRST_RELEASE` means "first release we loaded that had it".
   History starts at go-live; no backfill of older releases. (My call.)
2. Download `entities.csv.gz`, `bridges.csv.gz`, `redirects.csv.gz`,
   `provider_aliases.csv.gz`, `overlay_links.csv.gz` (Wikidata ids, 2.2 MB),
   `LICENSE.txt` to a temp dir; verify each sha256
   against `release.json`. Any mismatch fails the stage and loads nothing.
3. `PUT` the gz files to `@REEP_RAW.RELEASE_FILES/<stamp>/` (the original files
   are kept; ~250 MB a week compressed). `COPY INTO` transient landing tables.
4. Drop women's entities: bridges, aliases and redirects whose `reep_id` is a
   `women` entity are not carried past landing. Blank gender (most coaches,
   matches, stages, referees) can't be told apart at load, so it is kept in raw;
   staging decides (below). Players, teams and competitions are almost all
   tagged (`men` 435k / `women` 32k players).
5. Sanity guard: if landing `bridges` has fewer than 90% of the last loaded
   release's row count, fail without committing.
6. One explicit `BEGIN … COMMIT` (DDL and landing before `BEGIN`): insert new
   rows, insert removal rows for rows absent from this release, insert the
   `RELEASES` row as `LOADED`.

### Raw layout: `CAFC_DB.REEP_RAW`

| Table | Columns | Notes |
|---|---|---|
| `RELEASES` | `RELEASE_STAMP`, `GENERATED_AT`, `MANIFEST_SHA256`, `ROWS_BRIDGES`, `ROWS_ENTITIES`, `INGESTION_RUN_ID`, `STATUS`, `LOADED_AT` | One row per stamp |
| `ENTITIES` | file columns + `FIRST_RELEASE`, `ROW_HASH` | A new row when any column changes (e.g. a name fix) |
| `BRIDGES` | file columns + `FIRST_RELEASE` | One row per distinct (reep_id, provider, namespace, external_id) |
| `REDIRECTS` | `FROM_ID`, `TO_ID`, `FIRST_RELEASE` | Merged Reep ids |
| `PROVIDER_ALIASES` | file columns + `FIRST_RELEASE` | |
| `OVERLAY_LINKS` | `REEP_ID`, `QID`, `ENTITY_TYPE`, `FIRST_RELEASE` | Wikidata id per entity (144,510 players) |
| `REMOVALS` | `TABLE_NAME`, `ROW_KEY` (variant), `REMOVED_IN_RELEASE` | Rows present before, absent now |

`overlay_aliases` (Wikidata names in many languages) is not loaded.

### dbt: `dbt/models/staging/reep/` (`+schema: REEP_RAW_STAGING`)

- `stg_reep__bridges_current`: bridges in the latest loaded release (not
  removed since), men's/unknown only, redirects applied.
- `stg_reep__entities_current`.
- `int_reep__player_provider_ids`: one row per Reep player, with
  `impect_id`, `wyscout_id`, `transfermarkt_id`, `skillcorner_id`, `opta_id`,
  `capology_id`, `fbref_id`, `sofascore_id`, `statsbomb_id`. A column is null
  if Reep has more than one id for that provider on the entity.
- `int_reep__cafc_player_ids`: CAFC player id → provider ids, joined through
  `CORE.PLAYER_IDENTITIES` (IMPECT). A CAFC id that maps to more than one Reep
  player gets no row (and a warn test lists them).
- `int_reep__team_provider_ids` (men's teams only), `int_reep__coach_provider_ids`
  restricted to coaches that are `men`, or blank **and** carry an IMPECT coach id
  whose `IMPECT_RAW.COACHES.GENDER = 'MALE'`. (The builder confirms IMPECT's
  coach `GENDER` means the men's game rather than the person's sex; if it is sex,
  use "appears in a men's IMPECT iteration" instead, so female coaches in the men's
  game aren't dropped.) Blank-gender coaches with no such id are left out, so no women's coach can enter through a blank tag. Matches are
  not staged (non-goal). Staging always filters on an entity's current gender, so
  an entity re-tagged `women` later drops out even though its raw rows stay. (My call.)
- `int_reep__cafc_conflicts`: a review list, not a write to CORE. One row per
  conflict: a Reep player whose IMPECT ids resolve to more than one CAFC id (a
  likely CORE duplicate), a CAFC id that resolves to more than one Reep player,
  or Reep's Wyscout id for an IMPECT player differing from
  `IMPECT_RAW.PLAYERS.WYSCOUT_ID`. Columns: `conflict_type`, `reep_id`,
  `cafc_player_ids` (array), `detail`. Conflicting players get no row in
  `int_reep__cafc_player_ids`; Reep never overrides anything. (My call.)

Tests: unique `reep_id` on the provider-id models and on
`int_reep__cafc_player_ids`, unique `cafc_player_id` on `int_reep__cafc_player_ids`,
not-null keys. Freshness is on **the last successful check**, not the release
date: a singular test fails if the latest `CORE.INGESTION_RUNS` row with
`SOURCE_SYSTEM='REEP'` and `STATUS='SUCCESS'` is over 10 days old (warn until
`fmdb-sync` schedules it, then error). An `UP_TO_DATE` run counts as a success.
Reep's releases are not strictly weekly: on 10 Dec the latest was still
`2026-11-23.1` (17 days), so release age alone would cry wolf.

### Player photos: Wikidata and Wikimedia Commons

Measured 2026-12-10: 59,589 CAFC players have exactly one Wikidata id through
Reep, and **23,182** of those have a photo (Wikidata property P18). By FMDB league:
Premier League 86%, Championship 69%, League One 51%, League Two 32%,
Bundesliga and Serie A 60%, 2. Bundesliga 40%, MLS 72%; 9–14% in tiers 3–5
worldwide. A sample of 150 files: all free licences; ~70% CC BY / CC BY-SA
(credit and licence must be shown), 13% CC0, a few public domain. Median photo
year 2021; a third from 2023 or later, a third before 2018. Many are action
shots, not headshots.

**Module** `python/extract/wikimedia/photos.py`, `run(conn, run_id, dry_run=False)`,
run as the `photos` stage of `fmdb-sync` right after `reep` (and from the CLI):

1. QIDs to check: Reep players in `int_reep__cafc_player_ids` that have an
   `OVERLAY_LINKS` QID (skips with a log line if that model isn't built yet).
2. Wikidata: SPARQL `SELECT ?p ?img WHERE { VALUES ?p { … } ?p wdt:P18 ?img }`
   in batches of 400 QIDs to `https://query.wikidata.org/sparql`, 1 request a
   second (~150 requests, ~5 minutes). `wdt:` returns the best-ranked image(s).
3. Commons: for file names not yet in `COMMONS_FILES` (or not refreshed in 90
   days), `action=query&prop=imageinfo&iiprop=extmetadata|size|mime|url` on
   `https://commons.wikimedia.org/w/api.php`, 50 titles a request (~470 requests
   on the first run, a few dozen a week after).
4. One transaction: append changed `(QID, FILE_NAME)` pairs and removal rows to
   `ENTITY_IMAGES`; append new or changed file metadata to `COMMONS_FILES`.

User-Agent: `cafc-data-platform/1.0 (internal data pipeline)`, with no personal
contact details, following the platform's privacy rule (Wikimedia asks for a
descriptive agent; a club contact address can be added later if they ask).

**Raw** in a new schema `CAFC_DB.WIKIMEDIA_RAW` (a separate source from Reep):

| Table | Columns | Notes |
|---|---|---|
| `ENTITY_IMAGES` | `QID`, `PROPERTY` ('P18'), `FILE_NAME`, `LOAD_ID`, `INGESTION_RUN_ID`, `LOADED_AT` | A row when a pair first appears |
| `ENTITY_IMAGE_REMOVALS` | `QID`, `PROPERTY`, `FILE_NAME`, `LOAD_ID`, `LOADED_AT` | A pair that disappeared |
| `COMMONS_FILES` | `FILE_NAME`, `RECORD` (VARIANT, full imageinfo), `RECORD_HASH`, `LOAD_ID`, `LOADED_AT` | New version only on change |

**dbt** (`staging/wikimedia/`, `+schema: WIKIMEDIA_RAW_STAGING`, tag `reep`):
- `stg_wikimedia__commons_files`: file name, `image_url`, `description_url`,
  width, height, mime, `license_short_name`, `license_url`, `artist` (HTML
  stripped), `credit`, `attribution_required`, `photo_date`.
- `int_cafc_player_photos`: one row per CAFC player: `cafc_player_id`, `qid`,
  `file_name`, `image_url`, `thumbnail_url` (`Special:FilePath/<file>?width=400`),
  licence fields, and a ready `credit_line` ("Photo: <artist>, <licence>,
  via Wikimedia Commons"). If Wikidata lists several images, take the newest
  `photo_date`, then the first file name.
- Tests: unique `cafc_player_id`; `license_short_name` not null; no row whose
  licence isn't a free licence (CC0, CC BY*, CC BY-SA*, public domain, GFDL).

### Logging

The `reep` stage writes its own `INGESTION_RUNS` row (`SOURCE_SYSTEM='REEP'`,
uuid token). Notes: stamp, rows new, rows removed. A failure doesn't stop the
FMDB stages; the FMDB linker uses the latest loaded release and skips the Reep
route only if that release is over 60 days old.

## Left to the builder

- Whether to land `bridges` via `COPY` of the gz file directly (preferred) or pandas.
- Transient landing tables' names and cleanup.
- Exact provider list in `int_reep__player_provider_ids`: start with the ones above.
