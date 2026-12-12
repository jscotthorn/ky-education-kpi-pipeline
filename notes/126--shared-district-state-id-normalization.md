# 126 - Shared district and state ID normalization

Issue #61. The base is `feature/2025-26-kyrc26`. `develop` and `master` are not touched. Record `0068` is the decision. It supersedes `0010` and `0053`. `0002` still keeps `scripts/generate_report_drafts.py` out of this change. That file is not edited. A selection `district == 'State'` now matches 0 stored rows in any year, because a `999000` row stores district `All Districts`. The script's `state_row_mask` already accepts `State` or `All Districts` (the pull request #115 exception in record `0002`). `config/kde_sources.yaml` is not edited. No raw file is added or changed.

## Stored convention

`etl/identifiers.py` is the shared step. It runs when a module writes a KPI file, and again in `etl_runner.py` when the master file is combined, so an older processed file still lands on the same ids.

- A 1-3 digit district or state school code is stored as six digits: pad to three, then `000`. `165` becomes `165000`. `001` becomes `001000`. `999` becomes `999000`. A trailing `.0` on that short code is the same code (`165.0` becomes `165000`).
- A code of four or more digits stays. Schools (`165170`, `001010`) and totals KDE already printed as six digits stay.
- A trailing `.0` on a longer all-digit code is removed and the remaining digits stay. That does not put back a leading zero a float parse already dropped (`34165105.0` stays `34165105`). `safe_schools_events` reads `State School Id` as text, so the published id `034165105` is stored as `034165105`.
- Cooperative totals `901`-`909` stay. A placeholder of only zeros (`000`) stays.
- On a row whose school id is `999000`, district `State` or `---State---` is stored as `All Districts`. A blank district is not filled in.
- School names stay. `---State Total---` and `---District Total---` both can sit on `999000`. The pipeline key includes the school name, so those rows stay distinct.
- `district_number` stays the three-digit number. Values and `suppressed` are not changed. The step does not drop a row.

`out_of_school_suspension` and `school_courses` had no id changes. This step does not invent a state row for a module that has none.

## Full-file comparison

Every module was run twice into scratch directories that are not in git. The first run skipped the shared step. The second run stored the convention above. Row order is the write order. `last_updated` is the processing clock and was not compared. Every other column outside `school_id`, `school_code`, and `district` matched. Duplicate keys are `(district, school_id, school_name, year, student_group, metric)`.

| Module | Rows before | Rows after | Non-id mismatches | Duplicate keys after |
| --- | --- | --- | --- | --- |
| advanced_coursework | 646,900 | 646,900 | 0 | 0 |
| career_readiness_indicators | 16,689 | 16,689 | 0 | 0 |
| chronic_absenteeism | 2,552,831 | 2,552,831 | 0 | 0 |
| cte_participation | 157,861 | 157,861 | 0 | 0 |
| cte_pathways | 14,592 | 14,592 | 0 | 0 |
| district_school_list | 226,043 | 226,043 | 0 | 0 |
| dual_credit | 356,814 | 356,814 | 0 | 0 |
| english_learner_progress | 229,876 | 229,876 | 0 | 0 |
| financial_summary | 13,177 | 13,177 | 0 | 0 |
| gifted_talented | 3,965,469 | 3,965,469 | 0 | 0 |
| graduation_rates | 167,213 | 167,213 | 0 | 0 |
| kentucky_summative_assessment | 30,127,674 | 30,127,674 | 0 | 0 |
| kindergarten_readiness | 395,449 | 395,449 | 0 | 0 |
| novice_teachers | 144,013 | 144,013 | 0 | 0 |
| out_of_school_suspension | 300,410 | 300,410 | 0 | 0 |
| postsecondary_enrollment | 124,113 | 124,113 | 0 | 0 |
| postsecondary_readiness | 102,678 | 102,678 | 0 | 0 |
| safe_schools_climate | 495,731 | 495,731 | 0 | 0 |
| safe_schools_discipline | 2,671,995 | 2,671,995 | 0 | 0 |
| safe_schools_events | 5,628,387 | 5,628,387 | 0 | 0 |
| school_courses | 75,299 | 75,299 | 0 | 0 |
| secondary_enrollment | 45,974 | 45,974 | 0 | 0 |
| spending_per_student | 64,015 | 64,015 | 0 | 0 |
| student_enrollment | 1,418,288 | 1,418,288 | 0 | 0 |
| student_teacher_ratio | 12,050 | 12,050 | 0 | 0 |
| students_taught_by_ineffective_teachers | 102,959 | 102,959 | 0 | 0 |
| students_taught_by_out_of_field_teachers | 108,891 | 108,891 | 0 | 0 |
| teacher_certification | 38,828 | 38,828 | 0 | 0 |
| teacher_experience | 12,657 | 12,657 | 0 | 0 |
| teacher_turnover | 39,270 | 39,270 | 0 | 0 |
| teacher_working_conditions | 15,975 | 15,975 | 0 | 0 |

Widening a 3-digit code onto a 6-digit code that already existed did not produce a shared full key in any module. Climate and events also check the narrower key `(year, school_id, student_group, metric)` and both runs finished, so that narrower key did not collide either. Kindergarten is the example of two state rows that share `999000` after the step and stay distinct: 414 rows are `All Districts` / `---State Total---` (they were `State` / `999` / `---State Total---`) and 224 rows are `All Districts` / `---District Total---` (they were already `999000`).

The row counts in the table were produced on this VM's 12 Dec 2026 live KDE download. Four of them differ from the pinned `b1` mirror: `kindergarten_readiness` `395,417`, `safe_schools_climate` `495,729`, `student_teacher_ratio` `11,878`, and KSA 2026 `3,419,707`. The end-to-end tests stay on those pinned counts. Adopting the 7 Dec 2026 re-upload is a separate change.

`python3 etl_runner.py --skip-etl` combined the normalized files. 31 sources, 50,272,121 rows, duplicate keys 0. Peak RSS of that process was 638,420 KB. The normalized ETL run peaked at 2,544,844 KB. The skipped-step run peaked at 1,633,760 KB. After `State School Id` was read as text, events was rebuilt and the combine was run again. That second combine is recorded at the end of the Fayette section.

## Fayette County, year 2021 and later

`district == "Fayette County"` and `year >= 2021`: 1,504,328 rows in both runs of the full comparison. Value changes: 0. `suppressed` changes: 0. The district label stayed `Fayette County`.

25,661 of those rows changed `165` to `165000` on both `school_id` and `school_code`. Those are district totals. School rows that were already six digits stayed, except safe-schools events.

Events reads `State School Id` as text. The un-normalized file, from the float read, stored ids such as `34165105.0`. The stored id is `034165105`. Re-checked against that un-normalized file: 5,628,387 rows on both sides, 0 rows added or dropped, 0 mismatches outside `school_id`, `school_code`, `state_school_id`, `district`, and `last_updated`, and 0 duplicate keys on `(district, school_id, school_name, year, student_group, metric)`. Fayette events rows with `year >= 2021`: 188,626. Value changes: 0. `suppressed` changes: 0. Of those, 184,859 restored the leading zero (`34165105.0` to `034165105` and the same pattern on the other Fayette state school ids), 1,493 are district totals (`165` to `165000`), and 2,274 ids were already canonical. `school_code` on the school rows was already the six-digit school code and did not change. The 1,493 district-total rows are part of the 25,661 above.

The second `python3 etl_runner.py --skip-etl`, with the rebuilt events file and the other 30 normalized files, combined 31 sources and 50,272,121 rows. Duplicate keys: 0. Peak RSS of that process was 515,164 KB.

## Fixtures

`tests/test_district_state_ids.py` uses committed excerpts, each under 50 KB: 2023 discipline state `999` / `State`, KYRC23 legal sanctions already on `999000` / `All Districts`, 2023 CTE counts on `999` / `165` and KYRC23 rates on `999000` / `165000`, and KYRC25 spending which the module narrows to three digits before this step widens them again. The values in those tests are the published cells.
