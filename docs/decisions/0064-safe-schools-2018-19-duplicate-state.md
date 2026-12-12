# 0064 Which identical 2018-19 state row to keep

Status: unconfirmed

## Question

`SAFE_SCHOOLS_18-19.xlsx` publishes the state twice. `SCH_CD` `999` is district `State` and school `---State Total---`. `SCH_CD` `999000` has a blank district name and a blank school name. When every measure cell matches, which row is stored? When a cell differs, is the second copy dropped?

## What KDE changed

The workbook's state Behavior Events total is 91,033 students and 299,987 events. Both school codes carry that total. The 64 `TABLE` + `CATEGORY` pairs match on all 11 measure cells (0 differing cells) on the download recorded in `notes/122--safe-schools-2018-19-load.md`. The coversheet race and gender text says "Count of students of reporting category." The published cells override that sentence. Those cells equal `TOTAL_EVENTS` on every complete row.

## Options considered

Keep `999` and drop `999000` when the cells match. Keep `999000` and drop `999`. Keep both. Drop a differing copy. Store the race and gender cells as students because the coversheet says students, or store them as events because they equal `TOTAL_EVENTS`.

## Decision

No Scott choice names which identical copy to keep. The loader keeps `SCH_CD` `999`, district `State`, school `---State Total---`, which is the 2020-2023 state identity. It drops `999000` only when every measure cell matches that pair. A differing pair is kept under `999000` and is not renamed. The published data cells override the coversheet's "Count of students of reporting category." Race and gender cells equal `TOTAL_EVENTS` (0 exceptions on the complete rows), so they are stored as event counts. The identity of the identical state row is the unconfirmed part.

## Who decided and how we know

https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/89#issuecomment-6281188735 says the state row appears twice and a differing copy must not be dropped silently. The comment does not say which identical copy to keep. No later comment names the copy.

## Why

Reason not documented for which identical copy to keep. The matching cells make the stored measures the same either way. Keeping `999` continues the 2020-2023 state key. The race and gender treatment follows the data cells, which override the coversheet's "Count of students" text.

## Links

- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/89 (still open)
- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/76 (still open)
- `notes/122--safe-schools-2018-19-load.md`
- [0035](0035-safe-schools-2018-19-workbook.md)
- [0047](0047-workbook-demographic-labels-2018-19.md)

## Code check

`etl/safe_schools_2018_19.py` `resolve_duplicate_state` drops a `999000` row only when its measure cells match the `999` row for that `TABLE` and `CATEGORY`. A differing row is kept. Status above is unchanged.

## KDE guidance check

Verdict: no KDE guidance found. Flag only.

Not found: a KDE statement that says which of the two state rows is the official total, or that the race and gender columns are students rather than events. The coversheet says both "Count of students of reporting category" and "Count of total unduplicated events." The cells match the events sentence.
