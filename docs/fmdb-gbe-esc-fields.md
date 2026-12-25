# FMDB: GBE, ESC and nationality fields (for the app's GBE / ESC pills)

Measured 2026-12-17 from the FMDB API (read-only). FMDB Pro data is licensed for
internal use only.

**Sample**
- Players: 2,400 men's players based in England, 600 from each of the first four
  tiers (Premier League to League Two).
- Competitions: all 3,058 men's club competitions.

The field paths are the same in `FMDB_RAW.PLAYERS.RECORD` as in the API. The
section below repeats the counts over the full table from the dev rehearsal load.

## Full-table counts (dev rehearsal load, 2026-12-18)

Source: `CAFC_DB.FMDB_RAW_DEV_HUMARJI.PLAYERS`, latest version of each of the 453,618
men's players (women's players are excluded at load). The "England 1–4" column is
the same group as the sample: players at English clubs in tiers 1–4, 4,737 players
(tier 1: 1,837, tier 2: 1,097, tier 3: 1,142, tier 4: 661). These counts include
every registered player at those clubs, not just 600 per tier.

| Field | All men's players | England 1–4 |
|---|---|---|
| `gbe:status` | `FAIL` 399,321 · `EXEMPT` 43,138 · `PANEL` 5,937 · `PASS` 4,718 · `AUTO_PASS` 504 | `EXEMPT` 4,188 · `PASS` 340 · `PANEL` 131 · `AUTO_PASS` 78 |
| `gbe:qualified` | true 48,360 · false 405,258 (false = `FAIL` or `PANEL`) | — |
| `gbe:exemptionReason` | `nationality` 42,250 · `residency` 888 · null 410,480 | `nationality` 4,049 · `residency` 139 · null 549 |
| `gbe:accuracy:level` | `LOW` 396,593 · `HIGH` 56,137 · `MEDIUM` 888 | `HIGH` 4,439 · `MEDIUM` 139 · `LOW` 159 |
| `esc:status` | `NOT_APPLICABLE` 232,891 · `NOT_ELIGIBLE` 153,628 · `EXEMPT` 42,095 · `ELIGIBLE` 19,462 · null 5,542 | `EXEMPT` 4,043 · `NOT_APPLICABLE` 402 · `ELIGIBLE` 246 · `NOT_ELIGIBLE` 28 · null 18 |
| `isEUCitizen` | true 203,176 · false 250,442 | — |
| Second / third nationality | 62,958 / 4,678 | 1,783 / 373 |

What the full table confirms or adds:
- **`FAIL` exists.** It never appeared in the England sample, but it is the
  commonest status worldwide. The pill logic needs a "GBE fail" state.
- **Points cover every non-exempt player.** `totalPoints` is present for all
  410,480 non-exempt players (period `2027-Winter`). In every one of them, and in
  the 549 in England 1–4, `pointsBreakdown` adds up to `totalPoints`.
- **Section maximums are fixed** across all 410,480: internationalAppearances 10,
  domesticMinutes 12, continentalMinutes 10, lastClub 16, currentClub 12, total 60.
- **`esc:criteria` always has 8 entries** (448,076 players); it is absent only where
  `esc:status` is null (5,542).
- **`accuracy:level` LOW goes with `FAIL`.** 390,275 of the 399,321 `FAIL`s are
  `LOW` (9,046 `HIGH`). `LOW` is also common on `PANEL` (4,138 of 5,937) and `PASS`
  (2,164 of 4,718). `MEDIUM` appears only on the 888 residency exemptions. Treat a
  `LOW` result as FMDB's estimate rather than a firm verdict.
- **GBE bands** are unchanged: 5 / 4 / 5 / 14 / 11 / 3,019 competitions in bands 1–6.
- In SQL, test these fields with a cast (`RECORD:secondCountry:id::varchar is not
  null`). A bare `RECORD:secondCountry is not null` is true for every row, because
  a JSON null is not an SQL NULL.

## GBE (Governing Body Endorsement), `RECORD:gbe`

| Field | Values (count in sample) |
|---|---|
| `gbe:status` | `EXEMPT` 1,991 · `PASS` 257 · `PANEL` 81 · `AUTO_PASS` 71 |
| `gbe:qualified` | true 2,319 · false 81 (false = `PANEL`) |
| `gbe:qualifiedOrPanel` | true 2,400 |
| `gbe:exemptionReason` | `nationality` 1,856 · `residency` 135 · null 409 (null = not exempt) |
| `gbe:accuracy:level` | `HIGH` 2,186 · `MEDIUM` 135 · `LOW` 79 (there is also `accuracy:percentage`) |
| `gbe:detail:status:outcome` | `Exempt` / `Pass` / `Panel` / `Auto Pass` (mirrors `status`) |

**GBE points: yes.** FMDB calculates the points itself, for every non-exempt player
(409 of the 2,400 in the sample). They are in `gbe:detail:status`:

```json
{"period": "2027-Winter", "totalPoints": 29, "maxPoints": 60, "outcome": "Pass",
 "pointsBreakdown": {"internationalAppearances": 0, "domesticMinutes": 9,
   "continentalMinutes": 0, "lastClubLeaguePosition": 1,
   "lastClubContinentalProgression": 7, "currentClubLeagueQuality": 12}}
```

Each criterion has its own block with the inputs behind its points:
- `gbe:detail:internationalAppearances`, which also includes `fifaRanking` and the
  appearance percentage;
- `domesticMinutes` and `continentalMinutes`, with `pointsAwarded`, `maxPoints`,
  `band`, minutes played and minutes available;
- `lastClub` and `currentClub`, with the league name and band.

Exempt players have no points. Staff have their own blocks:
`gbe:headCoachStatus` and `gbe:assistantCoachStatus` on persons.

### Competition band, `GBEBand` on `CLUB_COMPETITIONS`

Each player record also carries their competition's band, as `clubsCompetitionGBEBand`.

| Band | Men's competitions | Examples |
|---|---|---|
| 1 | 5 | Premier League, Serie A, LaLiga, Bundesliga, Ligue 1 |
| 2 | 4 | Liga Portugal, Eredivisie, Jupiler Pro League, **Championship** |
| 3 | 5 | Süper Lig, Liga Profesional (ARG), Liga MX, MLS, Scottish Premiership |
| 4 | 14 | Czech, Greek, Danish, Swiss, Austrian, Croatian top flights |
| 5 | 11 | Ekstraklasa, Eliteserien, Allsvenskan, Serie B, Serbian SuperLiga… |
| 6 | 3,019 | everything else (the default), e.g. Saudi Pro League, Romanian Superliga |

League One is band 5 and League Two is band 6.

## ESC (Elite Significant Contribution), `RECORD:esc`

| Field | Values (count in sample) |
|---|---|
| `esc:status` | `EXEMPT` 1,853 · `NOT_APPLICABLE` 384 · `ELIGIBLE` 148 · `NOT_ELIGIBLE` 5 · null 10 |
| `esc:eligible` | true 641 · false 1,759 |
| `esc:exemptionReason` | `nationality` 1,853 · null 547 |
| `esc:youthPlayer` | true 794 · false 1,606 |

Other fields:
- `esc:youthCutOffDate`: born on or after 2003-01-01.
- `esc:fifaRanking` and `esc:nationTop50`.
- `esc:hasMatchData`.
- `esc:reason`: a readable sentence explaining the status.

**Criteria detail: yes.** `esc:criteria` is an array with one entry per ESC
criterion. Each entry has:
- `key`, for example `youthInternationalTop50`, `youthInternationalOutsideTop50`,
  `continentalYouthCompetition`, `continentalCompetition` or `domesticSeniorCompetition`;
- `label`;
- `requiredMatches` and `matches`;
- `periodMonths` (24);
- `applies` and `met`.

So a pill can show which criteria a player meets and how far short they are.

## Nationality, passports, UK status

- **Dual nationality: yes.**
  - `country`, `secondCountry` and `thirdCountry` hold the nationalities. In the
    sample, 972 players have a second nationality and 205 a third.
  - Each has an origin field: `nationalityInfo` and `secondNationalityInfo`. Values
    include "Born In Nation", "Relative Born In Nation", "Gained Citizenship Through
    Relative" and "Has Played For Nation". These are mostly null.
- **EU citizen:** `isEUCitizen`, a boolean (658 true). It reflects any EU passport.
  Example: an Argentine with an Italian second nationality is true.
- **Declared nation:** `declaredNation`, the international side the player has
  declared for (521 of 2,400 have one).
- **Residency:** `residentNation` (292 have one). This drives
  `gbe:exemptionReason = residency` (135).
- **Not in FMDB:**
  - no passport-document fields;
  - no UK settled or pre-settled status;
  - no visa or immigration status.

  The nearest fields are the residency-based GBE exemption and
  `permanentClubContract:noWorkPermit` (false for every player in the sample).
- **Homegrown:** `homegrownStatus`, a boolean (1,502 true).

## Four examples

| | English player (Championship) | EU national at a Championship club | EU passport holder at a Championship club | South American youth |
|---|---|---|---|---|
| Player | Jamie Jones, 37, Southampton | Nicolas Schmid, 29, Portsmouth | Martín Payero, 28, Watford | Aarón Anselmino, 21, Chelsea |
| Nationality | England | Austria (`isEUCitizen` true) | Argentina + Italy (`isEUCitizen` true) | Argentina |
| GBE | `EXEMPT` (nationality), no points | `PASS`, 19/60 points | `PASS`, 16/60 points | `PASS`, 19/60 points |
| GBE breakdown | — | domestic minutes 9, current league quality 10 | domestic minutes 6, current league quality 10 | domestic minutes 6, last club league 1, current league quality 12 |
| ESC | `EXEMPT` (UK nationality) | `NOT_APPLICABLE` (born before 2003) | `NOT_APPLICABLE` (born before 2003) | `ELIGIBLE`: youth player who met `continentalCompetition` and `domesticSeniorCompetition` |
| Homegrown | true | false | false | false |

An EU passport gives no GBE exemption: Schmid and Payero both need points.
The counts in the sections above come from the API sample; the full-table counts
are in "Full-table counts" near the top.

## Suggested pill logic

| Status | Pill |
|---|---|
| `gbe:status` = `EXEMPT` | "GBE exempt" (reason from `exemptionReason`) |
| `gbe:status` = `AUTO_PASS` or `PASS` | "GBE pass", with `totalPoints` / `maxPoints` |
| `gbe:status` = `PANEL` | "GBE panel" |
| `gbe:status` = `FAIL` | "GBE fail", with `totalPoints` / `maxPoints` (soften when `accuracy:level` is `LOW`) |
| `esc:status` = `ELIGIBLE` | "ESC eligible" |
| `esc:status` = `NOT_ELIGIBLE` | "ESC not eligible" (only applies to youth players) |
| `esc:status` = `EXEMPT` or `NOT_APPLICABLE` | No ESC pill |

Show `gbe:accuracy:level` when it is `LOW`.

**What staging exposes.** `stg_fmdb__players` has these columns:
- `gbe_status`, `gbe_exemption_reason`, `gbe_qualified`, `gbe_accuracy_level`;
- `gbe_points`, `gbe_max_points`, `gbe_points_breakdown`;
- `club_competition_gbe_band`;
- `esc_status`, `esc_eligible`, `esc_youth_player`, `esc_reason`, `esc_criteria`;
- `is_eu_citizen`, `nationality`, `second_nationality`, `third_nationality`,
  `declared_nation`;
- `homegrown`.

## Full `gbe` and `esc` structure (for a GBE tab)

This comes from the 2,400 player records already read from the API. These are
the same `RECORD` objects the dev load will store, so the structure will not
change, but it should still be confirmed once the dev load has run.

### `gbe`

```
gbe
├── status                 EXEMPT | PASS | AUTO_PASS | PANEL
├── exemptionReason        nationality | residency | null
├── qualified              bool   (false only for PANEL)
├── qualifiedOrPanel       bool
├── accuracy
│   ├── level              HIGH | MEDIUM | LOW
│   └── percentage         int (0-100)
└── detail                 (present for every player who is not exempt;
    │                       no section blocks for exempt players)
    ├── player             fullName, dateOfBirth, u21, u21CutOffDate,
    │                      parentClub, currentClub, nationalTeam
    ├── status             THE TOTAL
    │   ├── period         e.g. "2027-Winter" (the FA's assessment window)
    │   ├── totalPoints    int
    │   ├── maxPoints      60
    │   ├── outcome        "Pass" | "Auto Pass" | "Panel" | "Exempt"
    │   ├── reason         string | null
    │   └── pointsBreakdown   the six criterion scores, flat:
    │         internationalAppearances, domesticMinutes, continentalMinutes,
    │         lastClubLeaguePosition, lastClubContinentalProgression,
    │         currentClubLeagueQuality
    ├── internationalAppearances    SECTION, max 10
    │   ├── pointsAwarded, maxPoints
    │   └── values: appearances, totalCompetitiveFixtures, totalAvailableFixtures,
    │       appearancePercentage, competitivePercentage, fifaRanking, includeFriendlies
    ├── domesticMinutes             SECTION, max 12
    │   ├── pointsAwarded, maxPoints
    │   └── values: totalMinutesPlayed, totalAvailableMinutes, totalAppearances,
    │       percentageOfAvailableMinutes, percentageRange ("40-49%"), band ("Band 2")
    ├── continentalMinutes          SECTION, max 10 (same keys as domesticMinutes)
    ├── lastClub                    SECTION, max 16 = the two sub-criteria below
    │   ├── pointsAwarded, maxPoints
    │   ├── league                  name, band
    │   ├── leaguePosition          CRITERION, max 6: position, pointsAwarded, maxPoints
    │   └── continentalProgression  CRITERION, max 10: competition, pointsAwarded, maxPoints
    └── currentClub                 SECTION, max 12
        ├── pointsAwarded, maxPoints
        └── league                  name, band
```

**How it is named.** There are five sections:
- `internationalAppearances`
- `domesticMinutes`
- `continentalMinutes`
- `lastClub`
- `currentClub`

There are six scored criteria, keyed as in `pointsBreakdown`. Five map one-to-one
onto a section. `lastClub` splits into two criteria: `leaguePosition` and
`continentalProgression`. FMDB has no display labels for the sections; the
platform supplies its own. Staff have separate objects, `headCoachStatus` and
`assistantCoachStatus`, which are on persons, not players.

**Points, value and max.** Every section and every sub-criterion has
`pointsAwarded` and `maxPoints`, plus its raw values (minutes, percentages,
band, position, competition).

The maximums are fixed for every player in the sample:

| Section | Max |
|---|---|
| internationalAppearances | 10 |
| domesticMinutes | 12 |
| continentalMinutes | 10 |
| lastClub (leaguePosition 6 + continentalProgression 10) | 16 |
| currentClub | 12 |
| **Total** | **60** |

**Totals and accuracy.**
- `detail.status.totalPoints` is the total out of 60.
- In all 409 players with points, `pointsBreakdown` adds up exactly to `totalPoints`.
- In all 409, `lastClub.pointsAwarded` equals its two sub-criteria added together.
- `accuracy.level` and `accuracy.percentage` sit at the top of `gbe`.

**The 15-point line.** FMDB does not include the pass mark. Its `outcome` already
reflects the FA's thresholds, so the 15-point line must be a constant on the
platform. Check that constant against the FA's current rules.

### `esc`

```
esc
├── status            EXEMPT | ELIGIBLE | NOT_ELIGIBLE | NOT_APPLICABLE | null
├── eligible          bool
├── youthPlayer       bool
├── youthCutOffDate   "2003-01-01"
├── fifaRanking       int | null
├── nationTop50       bool
├── hasMatchData      bool
├── reason            string (readable sentence)
├── exemptionReason   nationality | null
├── exemptNation      string | null
└── criteria[]        always 8 entries
    └── number (1-8), key, label (FA wording), requiredMatches, matches,
        periodMonths (24), applies (bool), met (bool)
```

The eight criterion keys are:
- `youthInternationalTop50`
- `youthInternationalOutsideTop50`
- `continentalYouthCompetition`
- `domesticYouthCompetition`
- `seniorInternationalTop50`
- `seniorInternationalOutsideTop50`
- `continentalCompetition`
- `domesticSeniorCompetition`

ESC has no points. Each criterion is pass/fail: matches played against matches
required. For players who are not youth players, every `met` is false even when
`matches` exceeds `requiredMatches` (see the example below). So show
`met` only when `youthPlayer` is true.

### Full real example

Stephen Eustáquio: Swansea City (Championship), Canada and Portugal, so
`isEUCitizen` is true. He passes with 33 of 60 and scores in five of the six
criteria. This is the richest breakdown at a Championship club in the sample.

```json
{
  "name": "Stephen Eustáquio",
  "gbe": {
    "status": "PASS",
    "exemptionReason": null,
    "qualified": true,
    "qualifiedOrPanel": true,
    "accuracy": {
      "level": "HIGH",
      "percentage": 100
    },
    "detail": {
      "player": {
        "fullName": "Stephen Antunes Eustáquio",
        "dateOfBirth": "1996-12-21",
        "u21": false,
        "u21CutOffDate": null,
        "parentClub": null,
        "currentClub": "Swansea City",
        "nationalTeam": "Canada"
      },
      "status": {
        "period": "2027-Winter",
        "totalPoints": 33,
        "maxPoints": 60,
        "outcome": "Pass",
        "reason": null,
        "pointsBreakdown": {
          "internationalAppearances": 8,
          "domesticMinutes": 5,
          "continentalMinutes": 0,
          "lastClubLeaguePosition": 5,
          "lastClubContinentalProgression": 5,
          "currentClubLeagueQuality": 10
        }
      },
      "internationalAppearances": {
        "pointsAwarded": 8,
        "maxPoints": 10,
        "fifaRanking": 31,
        "competitivePercentage": 54,
        "includeFriendlies": false,
        "totalCompetitiveFixtures": 13,
        "totalAvailableFixtures": 13,
        "appearances": 7,
        "appearancePercentage": 54
      },
      "domesticMinutes": {
        "pointsAwarded": 5,
        "maxPoints": 12,
        "percentageOfAvailableMinutes": 47,
        "percentageRange": "40-49%",
        "band": "Band 2",
        "totalAvailableMinutes": 3544,
        "totalMinutesPlayed": 1717,
        "totalAppearances": 28
      },
      "continentalMinutes": {
        "pointsAwarded": 0,
        "maxPoints": 10,
        "percentageOfAvailableMinutes": 43,
        "percentageRange": null,
        "band": "Band 3",
        "totalAvailableMinutes": 780,
        "totalMinutesPlayed": 166,
        "totalAppearances": 4
      },
      "lastClub": {
        "pointsAwarded": 10,
        "maxPoints": 16,
        "league": {
          "name": "Portuguese Premier League",
          "band": "Band 2"
        },
        "leaguePosition": {
          "position": 1,
          "pointsAwarded": 5,
          "maxPoints": 6
        },
        "continentalProgression": {
          "competition": "UEFA Europa League",
          "pointsAwarded": 5,
          "maxPoints": 10
        }
      },
      "currentClub": {
        "pointsAwarded": 10,
        "maxPoints": 12,
        "league": {
          "name": "Sky Bet Championship",
          "band": "Band 2"
        }
      }
    }
  },
  "esc": {
    "status": "NOT_APPLICABLE",
    "eligible": false,
    "youthPlayer": false,
    "youthCutOffDate": "2003-01-01",
    "fifaRanking": 31,
    "nationTop50": true,
    "hasMatchData": true,
    "reason": "Stephen Eustáquio is not a Youth Player: ESC only applies to players born on or after 2003-01-01",
    "exemptionReason": null,
    "exemptNation": null,
    "criteria": [
      {
        "number": 1,
        "key": "youthInternationalTop50",
        "label": "Played in at least one Youth Competitive International Match for a National Association ranked in the top 50 places in the Aggregated FIFA World Rankings",
        "requiredMatches": 1,
        "matches": 0,
        "periodMonths": 24,
        "applies": true,
        "met": false
      },
      {
        "number": 2,
        "key": "youthInternationalOutsideTop50",
        "label": "Played in at least five Youth Competitive International Matches for a National Association ranked outside the top 50 places in the Aggregated FIFA World Rankings",
        "requiredMatches": 5,
        "matches": 0,
        "periodMonths": 24,
        "applies": false,
        "met": false
      },
      {
        "number": 3,
        "key": "continentalYouthCompetition",
        "label": "Played in at least one Continental Youth Competition Match",
        "requiredMatches": 1,
        "matches": 0,
        "periodMonths": 24,
        "applies": true,
        "met": false
      },
      {
        "number": 4,
        "key": "domesticYouthCompetition",
        "label": "Played in at least five Domestic Youth Competition Matches",
        "requiredMatches": 5,
        "matches": 0,
        "periodMonths": 24,
        "applies": true,
        "met": false
      },
      {
        "number": 5,
        "key": "seniorInternationalTop50",
        "label": "Played in at least one Senior Competitive International Match for a National Association ranked in the top 50 places in the Aggregated FIFA World Rankings",
        "requiredMatches": 1,
        "matches": 7,
        "periodMonths": 24,
        "applies": true,
        "met": false
      },
      {
        "number": 6,
        "key": "seniorInternationalOutsideTop50",
        "label": "Played in at least five Senior Competitive International Matches for a National Association ranked outside the top 50 places in the Aggregated FIFA World Rankings",
        "requiredMatches": 5,
        "matches": 7,
        "periodMonths": 24,
        "applies": false,
        "met": false
      },
      {
        "number": 7,
        "key": "continentalCompetition",
        "label": "Played in at least one match in a Continental Competition",
        "requiredMatches": 1,
        "matches": 14,
        "periodMonths": 24,
        "applies": true,
        "met": false
      },
      {
        "number": 8,
        "key": "domesticSeniorCompetition",
        "label": "Played in at least five Domestic Senior Competition Matches",
        "requiredMatches": 5,
        "matches": 53,
        "periodMonths": 24,
        "applies": true,
        "met": false
      }
    ]
  }
}
```

### What staging keeps, and what a breakdown model would need

`stg_fmdb__players` currently keeps:
- `gbe_points` and `gbe_max_points`;
- `gbe_points_breakdown`, the flat `pointsBreakdown` object with the six numbers;
- `esc_criteria` as a raw array.

It does **not** keep the per-section `detail` blocks: no per-section max, no
minutes, percentages, bands, positions or competitions. The six numbers alone
are enough for the stacked bar. The criterion lines need more.

A breakdown model (not built yet) would be `stg_fmdb__player_gbe_criteria`:
- **Grain:** one row per player and criterion (six rows for each non-exempt
  player), from the latest PLAYERS version.
- **Columns:** `fmdb_player_id`, `section` (one of the five),
  `criterion` (the `pointsBreakdown` key), `points_awarded`, `max_points`,
  `period`, and the criterion's values.
  - The values can be typed columns (`minutes_played`, `minutes_available`,
    `pct_of_available`, `pct_range`, `band`, `league_name`, `league_position`,
    `competition`, `appearances`, `fixtures`, `fifa_ranking`).
  - Or they can be one `detail` VARIANT for the app to read.
- **How to build it:** six `select … union all` branches, one per criterion, each
  pulling its own path. A FLATTEN doesn't work here, because `lastClub` nests two
  criteria and each section has different value keys.
- **Section totals:** a section total equals the criterion points, except
  `lastClub`, which is its two criteria added together.
- **Tests:** the criterion points for each player add up to
  `gbe_points` (`totalPoints`), and each criterion's points are ≤ its max.
- **ESC:** a matching `stg_fmdb__player_esc_criteria` would flatten
  `esc:criteria` to one row per player and criterion (8 rows each).
- **CAFC link:** both join to CAFC players through `int_fmdb__player_cafc`.
