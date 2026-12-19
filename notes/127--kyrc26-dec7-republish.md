# 127 - KYRC26 Dec 7, 2026 republish

Record `0069`. The base is `feature/2025-26-kyrc26`. `develop` and `master` are not touched. `config/kde_sources.yaml` changes only the KYRC26 overview comment. `scripts/generate_report_drafts.py` is not edited. No raw file is added to git. No ETL parser logic is changed.

## What KDE re-uploaded

KDE re-uploaded 36 of 48 public `datasets/2026` files on 7 December 2026, about 5:03–5:04 PM ET. Twenty-seven of those files are in scope for strict staging. This change adopts 26 of them and excludes one: `KYRC26_ACCT_English_Learners_Progress_Proficiency_Rate.csv`, under issue #147.

The 26 adopted files are 19 content changes plus 7 reorders. The twentieth content change is the English Learners file.

On 18 December 2026 (ET) this workspace sent HEAD for all 97 names in `tests/fixtures/kyrc26_files.yaml`. Every Last-Modified was Mon, 07 Dec 2026 22:03:37–22:04:52 GMT (5:03–5:04 PM ET). That stamp covers the 48 registered KYRC26 names as well. The adoption scope stays the 26 clean in-scope files named in record `0069`.

## Files measured on this workspace

Downloaded 18 December 2026 (ET) from live KDE `datasets`.

| File | Bytes | Rows | sha256 |
| --- | --- | --- | --- |
| `KYRC26_CTE_Career_Readiness_Indicators.csv` | 49,457 | 397 | `98c2b13d0820a8fe5fd8b910f14964b353823092bac68bc20365f82f60ef1a79` |
| `KYRC26_EDOP_Advanced_Courses_Participation_and_Performance.csv` | 877,026 | 5,958 | `4d86f2b35487531ba03e86146596474b1045d8aa8009f4bc9b39a8a7e8b08cfa` |
| `KYRC26_EDOP_Advanced_Courses_Offered.csv` | 798,847 | 4,909 | `740e14f0d4fa4ef6d63ffd8b37db192047be0206621f2984b0bd8ead0a7a9561` |
| `KYRC26_OVW_Advanced_Coursework.csv` | 701,577 | 3,942 | `dc3ba52d120f073d8322a8d641f86d766aad79125d1e903610c2d8e042df163d` |
| `KYRC26_ACCT_Index_Scores.csv` | 7,085,806 | 47,412 | `0856017da08eda5f30034cd621918dae8001963c6b458c8ca0e9af148d657e56` |
| `KYRC26_SAFE_Precautionary_Measures.csv` | 198,254 | 1,350 | `100b0bfb1473c725fdee2175bd1f3aec1264839741273e1d07571f25eced0354` |
| `KYRC26_ACCT_Kentucky_Summative_Assessment.csv` | 47,535,882 | 278,848 | `ca1363f9596c6d0fed32852d096cb47f2d63bf452f970cc84172f139cf2a0aa3` |
| `KYRC26_ASMT_Kentucky_Summative_Assessment.csv` | 91,032,364 | 579,700 | `2c8ad6377324b8502b3b514ca50655b69a0f93e277f360732e9bc9affc9fe908` |
| `KYRC26_ACCT_English_Learners_Progress_Proficiency_Rate.csv` (excluded) | 1,344,584 | 8,844 | `bd8d8753f2b1dae7ec2c9d697166a0dbd26c099f014f5b8e3caa39f7254f1924` |

The career, IB participation, and IB offered hashes match the 12 December 2026 issue comments on #94 and #78.

## Five end-to-end constants

Pull request #148 kept these on the pinned `b1` values so that pull request stayed on issue #61. This change moves them to the Dec 7 public files.

| Assertion | `b1` | Dec 7 |
| --- | --- | --- |
| Career readiness 2026 stars | 586 | 580 |
| Climate KPI rows | 495,729 | 495,731 |
| IB qualifying, state All Students | 42.0 | 166.0 |
| Advanced-coursework overview years | `{"2021", "2022"}` | `{"2021", "2024"}` |
| KSA 2026 rows / suppressed | 3,419,707 / 1,456,755 | 3,420,131 / 1,457,095 |

The career end-to-end test also asserts the 2026 state published cells. Those cells moved with the same file: graduates 49,751 to 49,773, industry certifications 18,286 to 18,308, work-based learning 5,115 to 5,165. The other career anchors still hold: Caldwell County High `081010` work-based learning 34.0, Bellevue High `032010` apprenticeship star and industry 7.0, Model High `606460` dual credit 5.0, no school code starting `880`, and 22 `GLEC` schools. Fixture-based career unit tests stay on the committed October excerpt (`49,751` / `18,286` / `5,115`).

Climate 2026 published cells still match: state All Students elementary 80.0 / 74.8, middle 71.3 / 65.5, high 68.6 / 64.0. Fayette climate 79.3 and Bryan Station 67.8 stay.

The KYRC26 overview `Collected School Year` is now `20232024` on every row, stored as 2024. KYRC23 overview stays 2021. The derived 2026 `ib_qualifying_score_rate` stays unstored. Record `0032` still holds that storage rule.

KSA 2026 state reading proficient/distinguished rates stay 50 / 48 / 49. Combined writing stays 41 / 47 / 45.

## Issues

- #78 is fixed by the Dec 7 IB files. State All Students is 272 tested and 166 qualifying. Tates Creek High is 69 tested and 48 qualifying. This change closes #78.
- #101 part 2 is fixed: the Dec 7 type-file Total and the location-file Total match. Part 1 remains: state `safe_students_affected_total` 86,009 against district sum 86,903. The issue stays open.
- #94 shifted: 2026 total graduates are now 49,773 / 47,045 / 45,051 at state / district sum / school sum. The mismatch remains. The issue stays open.
- #147 stays open. The Dec 7 English Learners file dropped 952 of 1,756 school/district blocks, including 334 with published numbers, and 44 Fayette rows across Ashland Elementary, Clays Mill Elementary, and Scapa at Bluegrass. Those three school names are absent from the live 8,844-row file on this workspace. The October / `b1` copy stays sha256 `5d1d4de0…`, 19,316 rows. English Learners test expectations are not changed.

## English Learners live download

`config/kde_sources.yaml` still registers the KYRC26 English Learners file on `url: kyrc26`. A live download on this workspace returns the Dec 7 8,844-row object. The October / `b1` bytes are not on live KDE, and a Wayback lookup from this workspace did not find them. `tests/fixtures/kyrc26_state_rows.yaml` still records 19,316 rows for that file. `tests/test_english_learner_progress_end_to_end.py` passed on this workspace (10 passed) because those tests use fixtures and synthetic files, not the live raw download. This change does not weaken or rewrite any English Learners assertion.

## Untouched

`scripts/generate_report_drafts.py` is untouched. `config/kde_sources.yaml` changes only the KYRC26 overview comment. Fixture excerpts under `tests/fixtures/` are untouched. `notes/126` still records the 12 December 2026 live-download counts from the ID-normalization comparison.
