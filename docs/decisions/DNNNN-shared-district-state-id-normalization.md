# DNNNN Shared district and state ID normalization

Status: accepted

This file uses the placeholder `DNNNN`. It does not take a number. The next free number in [README.md](README.md) stays `0068`.

## Question

Issue #61 asks for one shared step that stores every module's district and state ids in the 2024+ KYRC convention. [0010](0010-cte-2023-mixed-ids.md) and [0053](0053-spending-2024-25-three-digit-ids.md) kept the older 3-digit ids until that step. Does this step supersede those two records, and is the diff limited to ids and the state label, with a dashboard id check before anything ships?

## What KDE changed

Nothing in this record is a new KDE notice. The files already use both forms. 2020-2023 files, and a few later files that copied that layout, print state `999` / district `State` and district codes such as `165`. 2024+ KYRC files, and some 2023 republishes, print `999000` / `All Districts` and `165000`. No KDE crosswalk was found. See [0003](0003-shared-id-normalization.md).

## Options considered

Leave the mixed ids in place, as [0010](0010-cte-2023-mixed-ids.md) and [0053](0053-spending-2024-25-three-digit-ids.md) did until #61. Or normalize in the shared step those records deferred to, changing only the id and the state district label, and have the dashboard's id handling checked before a deploy.

## Decision

27 November 2026, 12:28 PM ET. Scott's words (exact): "Confirm D supersedes 0053 and 0010, with ID-only diffs and a dashboard ID check."

This record supersedes [0053](0053-spending-2024-25-three-digit-ids.md) and [0010](0010-cte-2023-mixed-ids.md). Both of those decisions were the wait until #61. [0011](0011-cte-2023-completion-rate-name.md) is a different record and is not changed.

The stored convention, which is the 2024+ form named in [0003](0003-shared-id-normalization.md) and in issue #61:

- A 1-3 digit district or state school code is stored as six digits: pad to three digits, then `000`. `165` becomes `165000`. `001` becomes `001000`. `999` becomes `999000`.
- A code of four or more digits stays as published. That covers schools (`165170`, `001010`) and totals KDE already printed as six digits.
- Cooperative totals `901`-`909` stay three digits. They are not district codes.
- A placeholder made only of zeros (`000`) stays `000`.
- On a row whose school id is `999000`, district `State` or `---State---` is stored as `All Districts`.
- `district_number` stays the three-digit number KDE printed. School names stay as each module already stored them. Values and `suppressed` are not changed. The step does not drop a row.

"Data Engineer" and "before any deploy" were part of Gremlin's question wording that Scott picked ("Data Engineer checks the dashboard's ID handling before anything ships"), not Scott's own words. The check is `preprocess-data.js` and `extract-fayette-kpi.js` in the dashboard repo, before any dashboard deploy. This repository does not edit those scripts. [0002](0002-report-scripts-out-of-scope.md) still keeps `scripts/generate_report_drafts.py` out of this change.

## Who decided and how we know

Scott, chat answer in Gremlin's chat, 27 Nov 2026, 12:28 PM ET, verified by Archivist. Source line: "Confirm D supersedes 0053 and 0010, with ID-only diffs and a dashboard ID check".

Repo comment: none

## Why

The issue body: school_id joins break between 2023 and 2024, so year-over-year district and state series do not line up. Scott's sentence confirms the step supersedes the two waits, that the diff is ids and the state label, and that the dashboard id check is part of shipping.

## Links

- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/61
- [0003](0003-shared-id-normalization.md)
- [0010](0010-cte-2023-mixed-ids.md)
- [0053](0053-spending-2024-25-three-digit-ids.md)
- [0002](0002-report-scripts-out-of-scope.md)
- `etl/identifiers.py`
- `notes/126--shared-district-state-id-normalization.md`

## Code check

Matches. `normalize_kpi_frame` in `etl/identifiers.py` is the shared step. `BaseETL.process`, `BaseETL.process_streaming_rows`, `BaseETL._save_outputs`, `KentuckySummativeAssessmentETL._write_kpi`, safe-schools climate, safe-schools events, and `normalize_aligned_kpi_row` in `etl_runner.py` call it. `scripts/generate_report_drafts.py` is not edited.

## KDE guidance check

Verdict: consistent. Flag only.

The target `999000` / `xxx000` / `All Districts` is the form KYRC files publish. Not found: a KDE crosswalk from `999` / `xxx` / `State` to those ids. The glossary defines a six-digit school code and a three-digit district code (https://reportcard.kyschools.us/glossary, not re-fetched). `district_number` stays that three-digit code.
