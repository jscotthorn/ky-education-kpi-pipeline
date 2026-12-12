# 122 — Load SAFE_SCHOOLS_18-19

`notes/104--kyrc26-file-to-etl-mapping.md` recorded this workbook as skipped. This note is the load. Issues #76 and #89 stay open. This note does not close them.

## File

| | |
| --- | --- |
| URL | https://www.education.ky.gov/Open-House/data/HistoricalDatasets/SAFE_SCHOOLS_18-19.xlsx |
| Bytes | 9,175,595 |
| md5 | `2d883fb003ae61a1e65396f0fa378208` |
| sha256 | `de5fa5e2f612ccf89c11ae46fb716aa2fbc5c5015d1685bcfc49d624d723fa7b` |
| Fetch | 2026-12-11 7:18:56.967501 PM ET through 7:18:59.193145 PM ET |
| Last-Modified | Sat, 19 Sep 2026 14:26:42 GMT |
| Mirror | none. The file is not in a regeneration mirror and is not committed. |
| Recheck | Same size, md5, and sha256 on 2026-12-11 7:41:59 PM ET from the local download. |

Sheets are `COVERSHEET` and `DATA`. `DATA` is 89,095 rows and 25 columns. There is no `DEMO` column and no `DGROUP` sheet. The coversheet field names (`ETH_WHITE`, `GEN_FEMALE`) are not the DATA headers (`WHITE_CNT`, `FEMALE_CNT`). The descriptions are the labels.

## Issue #76

The coversheet does not use `CSG` or `ACD`. There is no swap to apply. `demographic_mappings.yaml` is unchanged. `CSG` still maps to Students with Disabilities (IEP). `ACD` is still filtered out.

The race and gender descriptions say "Count of students of reporting category." `GEN_FEMALE`'s field name is the typo `Femail`. The stored group is `Female`, from the description, not that typo. `ETH_WHITE` is White, `ETH_BLACK` is African American, `ETH_HISPANIC` is Hispanic, `ETH_ASIAN` is Asian, `ETH_MULTI` is Two or More Races, `GEN_MALE` is Male. Those labels go through the shared mapper. `ETH_ALASKAN` is Native American/Alaska Native and `ETH_PACIFIC` is Hawaiian/Pacific Islander. Those two strings are not in the shared map. `etl/safe_schools_2018_19.py` rewrites them, before the mapper, to `American Indian or Alaska Native` and `Hawaiian/PI`. That rewrite is this module only.

`TOTAL_STUDENTS` is "Count of total unduplicated students for the reporting category." `TOTAL_EVENTS` is "Count of total unduplicated events for the reporting category."

On this download, including both state copies, 84,756 rows have a number in both gender cells and in `TOTAL_EVENTS`. The gender sum equals `TOTAL_EVENTS` on all 84,756. It equals `TOTAL_STUDENTS` on 55,803 and differs on 28,953. 19,397 rows have a number in all seven race cells and in `TOTAL_EVENTS`. The race sum equals `TOTAL_EVENTS` on all 19,397. The race and gender cells are event counts. `TOTAL_STUDENTS` is the `All Students` count. `TOTAL_EVENTS` is not stored again as a discipline group. `TOTAL_STUDENTS` and `TOTAL_EVENTS` have no stars and no blanks.

## Issue #89

The workbook is on both download lists. `safe_schools` feeds the events parser. `safe_schools_discipline` feeds the discipline parser. Each parser reads its own directory, so both registrations are required. `SAFE_SCHOOLS_17-18.xlsx` stays rejected.

Behavior tables go to events. Discipline-Resolutions and Legal Sanctions go to discipline. The state Behavior Events total is 91,033 students and 299,987 events. That matches the figure named on issue #89. There is no discrepancy with the published cells.

`SCH_CD` `999` is district `State`, school `---State Total---`. `SCH_CD` `999000` is district number `999`, school number `000`, with a blank district name and a blank school name. The two copies have the same 64 `TABLE` + `CATEGORY` pairs. All 11 measure cells match on every pair (0 differing cells). The `999000` rows are dropped. A pair that differs, or a `999000` row with no `999` pair, is kept under school code `999000`. It is not renamed to `---State Total---` or `---District Total---`. The kept state identity matches the 2020-2023 files. Which identical copy to keep is [0064](../docs/decisions/0064-safe-schools-2018-19-duplicate-state.md). Scott's comment required an explicit rule and forbade dropping a differing copy. It did not name which identical copy to keep.

A blank district name on a district row (school number `000`, not state `999`) is filled from that district's school rows when those rows share one district name. Fayette's blank district row becomes `Fayette County`, school `---District Total---`, school code `165000`, 6,035 students and 21,285 events. Adair is `Adair County`, school code `001000`.

Events keep the published `STATE_SCH_ID` as text when KDE published one. Bryan Station High School is `034165170`. Discipline uses the school code `165170`. School code `999` is not padded. This load does not change district or school ids. KYRC24 through KYRC26 event files still have float-mangled ids. That is pre-existing issue #61. It is not introduced or fixed here.

2019 location categories that later files do not publish are Athletic Field, Field Trip, Off-Campus, and Office. Socio-economic status is Free Meal Status, Reduced Meal Status, and Paid Meal Status. Those seven suffixes are stored. They do not get `safe_incident_rate_*`. The existing rate stays for suffixes the later files already calculate. State total rate is 3.295 (299,987 / 91,033). Kindergarten is 3.728 (5,733 / 1,538). Office is 1,243 students and 1,432 events and has no rate.

The location, context, and socio-economic `Total` equals the type `Total` on the entities where both are numbers. Those Totals are not stored as `safe_*_total`. Grade `Total` is `all_grades`. `Civil Damages` maps to `civil_proceedings_count`. `In-School Removal (INSR)` maps to `in_school_removal_count`. The 2019 header is shorter than the later "or In-District Removal (INDR) >=.5".

State anchors: out-of-school suspensions 34,345 students and 61,877 events; discipline unduplicated students 86,856; arrests 372 students and 407 events; civil damages 5; legal unduplicated students 3,169 and 4,689 events; kindergarten 1,538 / 5,733; preschool 107 / 333; grade 14 30 / 253.

A `*` is value NA with `suppressed` Y. A blank cell is omitted. A published 0 is kept. A published 1 and a published 2 are kept. Adair County Elementary out-of-school suspensions are 21 students. Female is 2. African American is `*`.

## 2020 and later

The CSV parsers are not entered for this xlsx. A 2020 state row run beside the workbook still stores out-of-school suspensions 28,027 and unduplicated students 91,644. The 2026 events fixture still stores 86,009. `data/raw` in this checkout does not hold the production 2020+ files, so a full output byte diff against `15214f1c66f7184ef4adf176dfa07ecfa6d9d7f6` was not run. `last_updated` is the run time and is not stable.

On the full workbook the events transform writes 672,283 rows. That is 645,150 published count cells plus 27,133 `safe_incident_rate_*` rows. The discipline output is 227,058 rows, which is the published count cells and includes no added rate. The long key `(district, school_id, school_name, year, student_group, metric)` has 0 duplicates in either output. No `999000` rows remain.

## Dashboard

No dashboard impact. 2019 is before the extract floor. `KPIS.md` says the dashboard extract reads Fayette County, year 2021 and later. `notes/120--crdc-suspension-collection-year.md` filters `year >= 2021`.
