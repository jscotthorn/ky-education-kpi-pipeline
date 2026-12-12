# Coverage gaps

These are series a consumer of this pipeline can be missing. The FCPS equity dashboard repository (`jscotthorn/fcps-equity-dashboard`) returned HTTP 404 to this pass, so the dashboard's own wording was not read. Classifications use this repository, its issues, and the KDE sources in [kde-guidance-sources.md](kde-guidance-sources.md).

Classes: `deliberate`, `dashboard scope, deliberate filter`, `planned or deferred`, `KDE publication gap`, `bug, fix in progress`, `fixed`, `comparison recorded`, `unconfirmed`.

## AP participation for 2023 onward

Classification: **KDE publication gap** for CRDC collections after 2021-22. The claim that only 2021-22 exists is not what this repo stores.

`etl/advanced_coursework.py` and `README.md` store the CRDC overview on the collection year: 2021 is the 2020-21 collection, from `KYRC23_OVW_Advanced_Coursework.csv`; 2022 is the 2021-22 collection, from `KYRC26_OVW_Advanced_Coursework.csv`. That labeling is the rule Scott set on 25 October 2026: the CRDC collection year is the KPI year everywhere. See [0048](0048-crdc-kpi-year-collection.md). Out-of-school suspension still stores those collections on the report-card year (2024 and 2026) until issue [#122](https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/122). No later CRDC collection is registered. Participation-and-performance files are a different measure and are registered for later report-card years (`config/kde_sources.yaml`, `advanced_coursework`). QA and the glossary describe CRDC as a biennial federal collection. No KDE sentence was found that says which year field to use.

## CTE participation and completion rates for 2025-26

Classification: **deliberate**. The same choice also leaves 2024-25 rates unstored.

`notes/104--kyrc26-file-to-etl-mapping.md` (20 October 2026) records Scott's decision not to store participants divided by enrollment, and not to store the calculated grade-12 completion rate, after that rate could not be checked against KDE's published 2024 percent. `notes/106--cte-participation.md` shows zero `cte_participation_rate` and zero `cte_completion_rate_grade_12` rows for 2025 and 2026. KYRC25 and KYRC26 files are count columns only. See [0007](0007-drop-calculated-cte-rates.md). KDE guidance flag: possible conflict, because this pass did not confirm whether the report-card site still displays a rate.

Second source, same choice. Scott, direct, 2026-10-25 11:24 AM ET, in his chat with the ECC manager bot (Moon); transcript checked by Archivist:

"I believe some of those gaps, like CTE participation/completion rates in 25-26, was due to changes in how KDE reported and our inability to generate them reliably and with fidelity to older years with the data at hand."

## High school CTE enrollment for 2024

Classification: **deliberate**.

`KPIS.md` and `notes/106--cte-participation.md`: KYRC24 does not emit `cte_high_school_enrollment_count` because `Total Number of Student` is the participant count (state All Students 143,415), not enrollment. KYRC25 and KYRC26 do publish `All High School Enrollments`.

## Graduation counts after 2021

Classification: **KDE publication gap** for the KYRC cohort files.

`notes/104--kyrc26-file-to-etl-mapping.md` says the KYRC cohort files emit only `graduation_rate_4_year` and `graduation_rate_5_year`. They have no count or total columns. `etl/graduation_rates.py` writes `graduation_count_*` when a grads column is present (`data_source` `2021_detailed`). CHG-2022, re-fetched here, says accountability "Counts are no longer available" and that "Current Year Graduates" is a different count that "does not align to cohort graduate rate" (https://www.education.ky.gov/districts/tech/sis/Documents/SRC_ReportingChanges_2022.pdf).

## Teacher working conditions only in alternate years

Classification: **deliberate**.

Impact Kentucky is stored once per administration, under 2020, 2022, 2024, and 2026. Odd-year files repeat the prior survey and are skipped. `notes/105.md` cites KDE advisory 20-151, impactky.org, Kentucky Teacher, and a KSBA briefing that lists administrations in 2019-20, 2021-22, and 2023-24 with no survey in the years between. The research cites the same cycle from Kentucky Teacher (IKY-2022, IKY-2024, IKY-2026: "administered every two years"). Those three articles were not re-fetched here. See [0014](0014-impact-kentucky-one-wave.md).

Separate gap, source choice recorded 27 November 2026: the refreshed datasets copy of `KYRC26_OVW_Teacher_Working_Conditions.csv` (md5 `2d813911b205483f422311f8a8e0f5e5`, Last-Modified Wed, 04 Nov 2026 13:21:19 GMT) includes districts 001-095. Eleven districts on the district-school list fetched the same day (177 districts plus the `---State---` row) are still absent: Clinton County `131`, Fulton Independent `186`, Hickman County `261`, Pineville Independent `493`, Southgate Independent `537`, Williamstown Independent `593`, Wolfe County `595`, Kentucky School for the Blind District `602`, Model Laboratory Schools at EKU `606`, Craft Academy `610`, and Kentucky National Guard Youth ChalleNGe Academies `880`. The UAT object is still the 15 October hash and still omits 001-095. Issue [#111](https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/111) stays open. The accepted source is the refreshed file, as published, when it is loaded. This page does not replace the raw file and does not regenerate processed output. [0060](0060-twc-kyrc26-refresh.md). Other files refreshed on 4 November stay in the ongoing review. The 15 October load is [0049](0049-kyrc26-files-loaded-15-oct-2026.md).

## 2021-22 climate and safety index

Classification: **loaded on this branch** ([0061](0061-register-2021-22-climate-index.md)).

`quality_of_school_climate_and_safety_survey_index_scores_2022.csv` is registered and loaded into `climate_index_score_{level}` and `safety_index_score_{level}`. [0042](0042-do-not-register-2021-22-climate-index.md) left it unregistered. That registration choice is superseded in part. The metric names in 0042 still stand. Data Engineer confirmed that the year loaded exactly as published. See [0061](0061-register-2021-22-climate-index.md).

## District staffing and finance figures for 2026

Classification: **KDE publication gap**.

`notes/105--kyrc26-completeness-audit.md`: `KYRC26_FT_Financial_Summary.csv` and `KYRC26_FT_Spending_per_Student.csv` are 404 on both containers. `notes/103--2025-26-kyrc26-data-update-plan.md` says the SRC finance calendar puts the 2024-26 financial-transparency release in May 2027, citing https://www.education.ky.gov/districts/tech/sis/Pages/School_Report_Card_Resources.aspx. CHG-2022, re-fetched here, states the standing rule: "Financial data are reported once audited financials are available in the spring following the initial School Report Card release."

## District per-pupil spending for 2024-25

Classification: **fixed**. Pull request [#119](https://github.com/jscotthorn/ky-education-kpi-pipeline/pull/119) merged on 2026-10-25 as `22f588ea0d34ebcc9431b2cdea1f14562fc8d0aa`. Issue [#118](https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/118) is closed.

`KYRC24_FT_Spending_per_Student.csv` and `KYRC25_FT_Spending_per_Student.csv` are school rows only. District and state totals for 2024 and 2025 come from the ten long files, registered on `url: kyrc25` in `config/kde_sources.yaml` at that commit. `etl/spending_per_student.py` still reshapes the level files onto the 2020-2023 labels: Fayette school code `165` and `---District Total---`, and the state row school code `999`, district `State`, `---State Total---`. The shared identifier step then stores `165000`, `999000`, and district `All Districts`. [#117](https://github.com/jscotthorn/ky-education-kpi-pipeline/pull/117) fixed comma parsing for the school file.

The ID width was [0053](0053-spending-2024-25-three-digit-ids.md), which [DNNNN](DNNNN-shared-district-state-id-normalization.md) supersedes. Primary source: https://github.com/jscotthorn/ky-education-kpi-pipeline/pull/119#issuecomment-6399994227 ("Decision (Scott, 2026-10-25 12:12 PM ET): #119 keeps 3-digit district/state IDs (165, 999) on the 2024-25 spending rows under the #114 precedent, until #61 converts them to 6-digit."). Moon's note is context: https://github.com/jscotthorn/ky-education-kpi-pipeline/pull/119#issuecomment-6399959209. Issue #118 had asked for 6-digit IDs.

## KYRC25 assessment files rewritten after the February 2026 final copy

Classification: comparison recorded. This is not a remaining gap.

The comparison is [republish-diffs/kyrc25-2026-rewrites.md](republish-diffs/kyrc25-2026-rewrites.md) (pull request [#124](https://github.com/jscotthorn/ky-education-kpi-pipeline/pull/124)). `config/kde_sources.yaml` already registers the later `datasets` copies on `url: kyrc25`. [kde-republishes.md](kde-republishes.md) R19 complies with [0052](0052-republish-supersedes-earlier.md). R20 complies for postsecondary readiness, 4-year graduation, and 5-year graduation. The 5-year copies are byte-identical, md5 `ddcd0df0de09e52291c98a78353b03ac`. R6 and issue #64 are a different case: [0055](0055-kyrc24-ineffective-teachers-visibly-broken.md) and [0025](0025-ineffective-teachers-copy-and-zeros.md).

## No state comparison rows

Classification: **dashboard scope, deliberate filter**.

Per Moon's audit of `fcps-equity-dashboard` `develop` `ce0c5a9`, the dashboard's preprocess step keeps only `district == 'Fayette County'` rows, so state rows are dropped there. Not verified by Archivist because that repo isn't readable from here. This pass got HTTP 404 for `jscotthorn/fcps-equity-dashboard`.

The pipeline is a separate fact. `notes/105--kyrc26-completeness-audit.md` says many KYRC26 files still have a `999000` state row, including both graduation files, chronic absenteeism, readiness, kindergarten, and CTE participation. Documented exceptions with no state row:

- CRDC out-of-school suspension (`notes/104--kyrc26-file-to-etl-mapping.md`)
- KYRC26 student-teacher ratio (`etl/student_teacher_ratio.py`: school rows only)

Report drafts stay out of scope under [0002](0002-report-scripts-out-of-scope.md). Scott later approved the pull request #115 state-row lookup (`State` or `All Districts`) as a narrow exception. This pass did not run the script.

## KYRC26 files from 15 October 2026

Classification: **unconfirmed** as a decision to treat those bytes as final.

`notes/103--2025-26-kyrc26-data-update-plan.md` says the datasets objects were last modified 15 October 2026 at 10:00 UTC, and that both containers should be re-HEAD'd after the review window that runs through 26 October 2026. A KDE recheck routine is scheduled for 27 October 2026 at 9 AM ET (per Moon). See [0049](0049-kyrc26-files-loaded-15-oct-2026.md).
