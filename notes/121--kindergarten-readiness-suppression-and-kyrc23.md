# 121 - Kindergarten readiness suppression, headers, and KYRC23 keys

Wave 2 batch I. Issues #96, #90, the kindergarten half of #95, and the #91 check. The base is `feature/2025-26-kyrc26` at `15214f1c66f7184ef4adf176dfa07ecfa6d9d7f6`. `develop` and `master` are not touched.

`BaseETL.convert_to_kpi_format` is not modified. Per-metric suppression is a module override in `etl/kindergarten_readiness.py`, the same shape as `cte_participation.py`.

Record 0037 still holds. KYRC24-26 store the published percent. They do not emit `_count` or `_total`. The 2018-21 count stays `round(percent / 100 * tested)` when NUMBER TESTED is published. No new rate is computed. Record 0054 still holds. A `*` is NA with suppressed Y. A blank cell is omitted. A published 0 stays 0 with suppressed N.

## #96 Published percent, blank tested count

A row with SUPPRESSED Y, NUMBER TESTED blank, and a published total-ready percent already stored that percent. The row-level flag had been flipped to N when the row had readiness data, so the rate was not nulled. The unpublished count and total were omitted. The override names them. The rate and any published component percent stay as published, suppressed N. A published 0 stays 0. The count is not computed. The count and total are NA with suppressed Y.

The branch runs on every file that has a NUMBER TESTED column. That is 2018-21, including `KSCREEN_17-18.xlsx` and `KSCREEN_18-19.xlsx`. It does not run on 2022-23, which have no tested-count column, and it does not run on the KYRC24-26 composites.

On the annual files the pattern is 3,970 rows in 2020 and 3,601 in 2021. Of those, 1,026 in 2020 and 920 in 2021 are prior setting All Students and a demographic other than All Students. That is the count in the issue. Zero rows in the pattern have demographic All Students. Prior-setting metrics for a demographic other than All Students stay unemitted. The new count and total are written only for prior setting All Students.

On the workbooks the same prior-setting All Students pattern is 1,021 rows in 2018 and 1,034 rows in 2019. Each row adds `kindergarten_readiness_count` and `kindergarten_readiness_total` as NA / Y. That is 2,042 KPI rows in 2018 and 2,068 in 2019. Nothing already stored changes. The workbooks were fetched 11 December 2026, 8:16 PM ET. `KSCREEN_18-19.xlsx` is 12,129,216 bytes, md5 `f872ffbd837f17eafe95054e2ddf5efb`. `KSCREEN_17-18.xlsx` is 12,060,237 bytes, md5 `33f123976db5a2cbfa38bee20952aaa7`. Both match the hashes in `notes/104`.

Issue #96 also says the internal names `ready_count` and its siblings hold percents on KYRC24-26, and that renaming them `*_percent` could be considered. Those names are column targets, not stored KPI names. `Ready` and workbook `READY` stay distinct because they map to `ready_count` and `ready_percent`. Renaming the composite target would not change a dashboard metric. It is not done here.

The older shape is unchanged: suppressed Y, a published NUMBER TESTED, and a blank percent still stores the rate and the count as NA/Y, and stores the tested count as NA.

## #90 Component headers

2020-23 component headers are `PERCENT READY WITH INTERVENTIONS`, `PERCENT READY ` (trailing space), and `PERCENT READY WITH ENRICHMENTS ` (trailing space). Exact match still wins. A strip-and-casefold match is used only when every exact header that folds to that key has one target. `Ready` (composite ready percent) and workbook `READY` (ready percent) both fold to `ready` and stay distinct.

2022 and 2023 have no NUMBER TESTED column. They store a readiness rate and the component rates. They do not store a total, a count, or a prior-setting rate. Those prior-setting percents are not invented.

## #95 Kindergarten republish-only keys

`KYRC23_ASMT_Kindergarten_Screen_Composite.csv` is registered with `url: kyrc_datasets`. The parser keeps only Non-Economically Disadvantaged, Non-English Learner, and Students without IEP. The source labels are `Non Economically Disadvantaged`, `Non English Learner`, and `Student without Disabilities (IEP)`. Each group is 5,042 source rows, 15,126 in total.

The cells are percents. The composite path stores them as published percents. No count is computed. Prior setting All Students with a numeric total-ready cell is 2,370 published `kindergarten_readiness_rate` rows. 172 more are NA/Y. 2,370 + 172 = 2,542 source rows, times four metrics, is 10,168 KPI rows. Suppressed N is 9,480. Suppressed Y is 688. A blank row is omitted.

A key the annual `kindergarten_screen_2023.csv` already supplies is not written from the republish. Where both files publish a number for the same readiness cell, the numbers match. 21,963 annual blanks are `*` on the republish (often ` *`). Those cells are not loaded. School codes stay as each file publishes them. The republish district total is `165000` and the state row is `999000` / `All Districts`. The annual 2023 district total stays `165` and the state row stays `999` / `State`. Issue #61 is not this change.

Other modules that skip a KYRC23 republish are unchanged. Record 0043 stays `accepted, code differs (follow-up open)` for that reason. The mirror pin is `docs/decisions/DNNNN-kyrc23-kindergarten-mirror.md`. Scott's words (exact), 11 December 2026, 7:19 PM ET, Gremlin's chat: "Approve the KYRC23 kindergarten mirror addition and launch Batch I." Repo comment: none.

## #91 Breathitt year

`kindergarten_screen_2023.csv` has 91 Breathitt County rows with SCHOOL YEAR `20022023`. All 91 are the district total, school code `061`. `extract_year` already takes the last four digits, so the year is 2023. No year-parsing change.

Those 91 rows match `KYRC23` Breathitt `061000` (`All Schools`, stored as `---District Total---`) on the four readiness percents: 24 rows publish a number on each column and the numbers are equal, 67 rows are blank on both files, and 0 cells differ. The KYRC23 school year on those rows is `20222023`.

## Output diff

Both sides used the same on-disk files and `config/mappings.yaml`. `last_updated` was ignored. A blank value matches a blank value. `63.2` and `63.20` match.

| Year | Common keys | Value or suppressed changed | Removed | Added |
| --- | --- | --- | --- | --- |
| 2020 | 33,243 | 0 | 0 | 17,967 |
| 2021 | 33,129 | 0 | 0 | 17,635 |
| 2022 | 7,973 | 0 | 0 | 23,919 |
| 2023 | 8,060 | 0 | 0 | 34,348 |
| 2024 | 46,315 | 0 | 0 | 0 |
| 2025 | 46,706 | 0 | 0 | 0 |
| 2026 | 46,597 | 0 | 0 | 0 |

2021 additions are component rates and the #96 NA count and total. `kindergarten_readiness_rate` for 2021 is 7,937 rows before and after, 0 added, 0 removed, 0 changed. 2022 additions are component rates only. 2023 additions are the annual-file component rates plus the 10,168 republish rows. 0 of those republish keys overlap the original 8,060 keys. Duplicate keys on `(district, school_id, school_name, year, student_group, metric)` are 0 before and 0 after. Added count and total rows with a numeric value: 0.

2022 is smaller than 2021 after the change (31,892 vs 50,764) because 2022 has no NUMBER TESTED. It does not gain the #96 count and total, and it still does not emit prior-setting rates. 2023 is 42,408: the annual file's 32,240 rows plus the 10,168 republish rows. 2024-26 are unchanged, so the composite path did not start computing a rate.

2018 and 2019 were not in that first diff. The same code on `KSCREEN_17-18.xlsx` and `KSCREEN_18-19.xlsx` adds 2,042 rows in 2018 and 2,068 in 2019. All of them are the NA / Y count and total. The count is in the #96 section.

### Fayette County, year >= 2021

3,852 rows added. 0 changed. 0 removed. The dashboard excludes 2021. Every previously emitted 2021 row is unchanged, including every Fayette `kindergarten_readiness_rate` (407 common, 0 added, 0 changed).

| Year | Added | What was added |
| --- | --- | --- |
| 2021 | 933 | 277 of each component rate, plus 51 `kindergarten_readiness_count` and 51 `kindergarten_readiness_total`, all NA / Y |
| 2022 | 1,224 | 408 of each component rate. No count, no total, no new readiness rate |
| 2023 | 1,695 | 114 `kindergarten_readiness_rate` (107 published, 7 NA / Y) and 527 of each component rate |
| 2024-26 | 0 | |

The 114 rates are the three new groups. Fayette district total `165000`, Non-Economically Disadvantaged, is 69. Students without IEP is 52. Non-English Learner is 55. All three are suppressed N. Of the 1,695, 456 come from the republish (114 times the rate and the three components) and 1,239 are component rates on the annual file beside rates that were already stored.

## Files read

Fetched 11 December 2026. Times are ET. The KYRC23 `datasets` copy is the file this change pins. The annual 2020-23 files were already registered and were re-read for the diff. KYRC24 and KYRC25 match the hashes in `notes/104`. KYRC26 does not. This change does not register a new KYRC26 object. Both sides of the diff used the bytes below, and 2026 has 0 value changes on those bytes. The object notes/104 recorded is 12,217,676 bytes, md5 `bd0b049272df6a48149539d18d367449`.

| File | URL | Bytes | md5 | sha256 | Last-Modified | Fetch (ET) | Mirror path |
| --- | --- | --- | --- | --- | --- | --- | --- |
| KYRC23 composite | `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC23_ASMT_Kindergarten_Screen_Composite.csv` | 12,186,049 | `144fd82afecea7722472d8205142db6d` | `61f6e9aa24b7ffc4e87156a4879eef6ee7cbe6dd6b93c4f03a32e1e665c484e2` | Thu, 14 May 2026 19:11:26 GMT | HEAD 07:24:28 PM. GET 07:24:38–07:24:38 PM | `datasets/2023/KYRC23_ASMT_Kindergarten_Screen_Composite.csv` |
| KYRC23 UAT, same bytes, not pinned | `https://kdeschoolreportcard.blob.core.windows.net/datasetsuat6051276/KYRC23_ASMT_Kindergarten_Screen_Composite.csv` | 12,186,049 | `144fd82afecea7722472d8205142db6d` | `61f6e9aa24b7ffc4e87156a4879eef6ee7cbe6dd6b93c4f03a32e1e665c484e2` | Tue, 06 Oct 2026 20:27:30 GMT | HEAD 07:24:28 PM. GET 07:24:38–07:24:39 PM | not pinned |
| kindergarten_screen_2023.csv | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/kindergarten_screen_2023.csv` | 13,429,629 | `8c17b0dbe406df8358c0e8036d55ed92` | `facbe336d7087d6a3e68eea334e0b2f72478c3125264b7f875a5db1e324887e7` | Wed, 07 Feb 2024 14:37:47 GMT | GET 07:24:39–07:24:52 PM | already registered, historical host |
| kindergarten_screen_2022.csv | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/kindergarten_screen_2022.csv` | 13,742,545 | `73e4162b6c556ffa9ed6e5ba73804a95` | `3b36df2978c2f7d72c957e8dcde23e78f8a4dc4eec2e0229f0ef8efdfe74f192` | Thu, 08 Feb 2024 16:42:18 GMT | GET 07:24:52–07:25:06 PM | already registered, historical host |
| kindergarten_screen_2021.csv | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/kindergarten_screen_2021.csv` | 14,423,501 | `6676e2333922db2f69d81fc49785640a` | `cbe75d7cfa71d62e2be0942dbde90084d858658921f1e20c4fd05735bf1d237f` | Fri, 09 Feb 2024 15:53:03 GMT | GET 07:25:06–07:25:19 PM | already registered, historical host |
| kindergarten_screen_2020.csv | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/kindergarten_screen_2020.csv` | 14,745,528 | `7937cae09c25119e5796a43ea25c31d7` | `e335e14fed9b19db3f23a3c57d402f45a89ee2bcdeef07146ec7ef653888e203` | Fri, 09 Feb 2024 20:32:37 GMT | GET 07:25:19–07:25:31 PM | already registered, historical host |
| KYRC24 composite | `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC24_ASMT_Kindergarten_Screen_Composite.csv` | 11,736,280 | `e1a4fd2afa82f00ccab4ccbc6bcb0577` | `6f083f8198b5ac5ee5bb20da9cd1517cfa54778f6ce03e7debeb7d7d20060ad0` | Thu, 14 May 2026 19:11:29 GMT | GET 07:29:45–07:29:46 PM | already registered |
| KYRC25 composite | `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC25_ASMT_Kindergarten_Screen_Composite.csv` | 12,354,057 | `59c8c7f533b97fdffab1c73b9b38705e` | `62a44c70f9fb15e40acc67889c609389a8993bfee4bbde9cf800c1ff6c171629` | Fri, 09 Oct 2026 19:40:35 GMT | GET 07:29:46–07:29:46 PM | already registered |
| KYRC26 composite, not adopted | `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC26_ASMT_Kindergarten_Screen_Composite.csv` | 12,218,863 | `656afe28d4614ee50c5b2b0e24606d11` | `3c028c0059ca1a3623ea1f339d6e3fcacb54f319653331b0f6302bf403feac69` | Mon, 07 Dec 2026 22:04:50 GMT | GET 07:29:46–07:29:47 PM | not a new registration |

## Fixtures

Each file is a verbatim raw row, under 50 KB.

- `tests/fixtures/kindergarten_readiness/kindergarten_screen_2021_blank_tested.csv` — source line 17847 of `kindergarten_screen_2021.csv` (md5 `6676e2333922db2f69d81fc49785640a`). Fayette `165`, African American, prior All Students, SUPPRESSED Y, NUMBER TESTED blank, TOTAL PERCENT READY 63.2. Issue #96.
- `tests/fixtures/kindergarten_readiness/KSCREEN_18-19_blank_tested.xlsx` — DATA row 17331 of `KSCREEN_18-19.xlsx` (md5 `f872ffbd837f17eafe95054e2ddf5efb`). Fayette Arlington `165005`, ETB, prior All Students, SUPPRESSED Y, NUMTESTED blank, TOTALREADY 18.2, enrichments 0. Issue #96.
- `tests/fixtures/kindergarten_readiness/kindergarten_screen_2023_breathitt.csv` — source line 6334 of `kindergarten_screen_2023.csv` (md5 `8c17b0dbe406df8358c0e8036d55ed92`). Breathitt `061`, SCHOOL YEAR `20022023`, All Students, components 76 / 20 / 4, total ready 24. Issues #90 and #91.
- `tests/fixtures/kindergarten_readiness/KYRC23_ASMT_Kindergarten_Screen_Composite.csv` — source lines 20914 and 20923 of the datasets file (md5 `144fd82afecea7722472d8205142db6d`). Line 20914 is Fayette `165000` All Students, 51 / 40 / 9 / 49, and is not loaded. Line 20923 is `Non Economically Disadvantaged`, Total Ready 69. Issue #95.

## notes/104 checklist

1. Suppression and row counts are compared with the prior year in the table above. 2022 is smaller than 2021 because it has no tested count. 2023 is larger than 2022 by the republish groups and by the component rates both years now store. 2024 matches 2025 and 2026 in having no count or total. No previously emitted key changes.
2. The diff is against output from the base-branch parser on the same files, not two runs of this branch.
3. The fixtures are one real row each for the 2021 blank-tested published percent, the 2018-19 workbook form of that same pattern, the 2022-23 component headers with no tested count, and the republish. The republish fixture also includes the All Students row that must not be loaded.
4. The KYRC23 file is no longer skipped. Loading every group would write a second district total under `165000` for groups the annual file already stores as `165`. The sibling annual file does produce those rows. The filter keeps only the three groups the annual file lacks.
5. Kindergarten state rows on the composites are `999000` / `All Districts`. Annual 2018-2023 state rows are `999` / `State`. The republish state row stays `999000` / `All Districts`. The annual state row stays `999` / `State`. This change does not require a new `999000` row on the annual file.
6. The pytest compare report is in the pull request body. The per-script diff is not committed.
