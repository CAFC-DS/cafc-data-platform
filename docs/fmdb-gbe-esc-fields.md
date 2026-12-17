# FMDB: GBE, ESC and nationality fields (for the app's GBE / ESC pills)

Measured 2026-12-17 from the FMDB API (read-only). FMDB Pro data is licensed for
internal use only.

**Sample**
- Players: 2,400 men's players based in England, 600 from each of the first four
  tiers (Premier League to League Two).
- Competitions: all 3,058 men's club competitions.

The dev rehearsal load will repeat these counts over the full table. The field paths
are the same in `FMDB_RAW.PLAYERS.RECORD` as in the API.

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
The counts above come from a sample read from the API. After the dev load, they
will be re-run over the full PLAYERS table.

## Suggested pill logic

| Status | Pill |
|---|---|
| `gbe:status` = `EXEMPT` | "GBE exempt" (reason from `exemptionReason`) |
| `gbe:status` = `AUTO_PASS` or `PASS` | "GBE pass", with `totalPoints` / `maxPoints` |
| `gbe:status` = `PANEL` | "GBE panel" |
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
