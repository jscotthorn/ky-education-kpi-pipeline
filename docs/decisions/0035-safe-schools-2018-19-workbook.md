# 0035 Register the 2018-19 safe-schools workbook for events

Status: accepted

## Question

Should `SAFE_SCHOOLS_18-19.xlsx` be loaded for safe-schools events?

## What KDE changed

The workbook publishes state totals of 91,033 students and 299,987 events. It has no DEMO or DGROUP sheet. `config/kde_sources.yaml` says the same workbook has no climate table.

## Options considered

Leave the workbook out, or register it for `safe_schools_events` with the same cell rules as pull request #100.

## Decision

19 October 2026. Scope expanded: also register `SAFE_SCHOOLS_18-19.xlsx` for `safe_schools_events`. A star is NA with `suppressed` Y. Blanks are skipped. Zeros are kept. Same cell rules as pull request #100.

## Who decided and how we know

https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/89#issuecomment-6281041500 posted on the `jscotthorn` account through the Cursor GitHub App.

## Why

The comment names the state totals and the missing DEMO and DGROUP sheets, and still adds the file for events. Reason for adding 2018-19 now: the workbook exists and the events series can use it. Reason beyond that: not documented.

## Links

- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/89 (still open)
- Pull request https://github.com/jscotthorn/ky-education-kpi-pipeline/pull/100
- `config/kde_sources.yaml` (registered for events and for discipline)
- `notes/122--safe-schools-2018-19-load.md`

## Code check

The code matches. The events parser loads `SAFE_SCHOOLS_18-19.xlsx`. A star is NA with `suppressed` Y. A blank is omitted. A published 0 is kept. `config/kde_sources.yaml` lists the workbook under `safe_schools` and under `safe_schools_discipline`. The state Behavior Events total stored from the file is 91,033 students and 299,987 events. The events transform writes 672,283 rows: 645,150 published count cells plus 27,133 `safe_incident_rate_*` rows.

## KDE guidance check

Verdict: no KDE guidance found. Flag only.

Not found: a KDE statement that the 2018-19 workbook should or should not be joined to the later events series.
