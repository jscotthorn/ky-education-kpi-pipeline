# 0047 Read 2018-19 workbook demographic labels from the workbook

Status: superseded (in part)

Superseded in part by [0062](0062-non-military-alias.md). The only part replaced is the Non-Military label. 0047 still stands for every other 2018-19 demographic choice. The 2018-19 code mappings in `demographic_mappings.yaml` are unchanged. The graduation and readiness workbooks apply a hard-coded crosswalk for `LEN` and `ELN`. The code does not open the coversheet. `ACD` and `ACO` are still not read from it. The per-workbook label read is still not implemented.

## Question

Some 2018-19 workbooks use DEMO codes that do not match the labels in that workbook's own DGROUP sheet. Should one shared mapper keep winning?

## What KDE changed

The workbook's own coversheet or DGROUP labels disagree with the shared demographic map in at least one series. The check named in the decision is the 2019 state disability count against the 2020 count.

## Options considered

Leave `demographic_mappings.yaml` as the only map, or where the swap exists, read the workbook label before the shared mapper.

## Decision

18 October 2026. One cross-module audit. For 2018-19 workbooks, compare DEMO codes with that workbook's own DGROUP or coversheet labels. Use the 2019 state disability count against the 2020 count as the check. Where the swap exists, read the workbook label before the shared mapper, the same pattern as gifted. `demographic_mappings.yaml` stays unchanged.

## Who decided and how we know

https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/76#issuecomment-6251820847 posted on the `jscotthorn` account through the Cursor GitHub App.

## Why

The comment says the workbook's own label is the source when it disagrees with the shared map. The gifted pipeline is the pattern already used. Reason the codes were swapped in the source file: not documented.

## Links

- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/76 (still open)
- `demographic_mappings.yaml` (unchanged by this decision)

## Code check

`demographic_mappings.yaml` mappings are unchanged. The Non-Military label is the part superseded by [0062](0062-non-military-alias.md): the shared yaml maps the 2024-26 label `Non-Military` to `Non-Military Dependent`. That alias does not edit the 2018-19 code mappings. `GRADUATION_RATE_18-19.xlsx` and `TRANSITION_READINESS_ACCOUNTABILITY_18-19.xlsx` apply a hard-coded crosswalk before the shared mapper for `LEN` (Non-English Learner) and `ELN` (Non-English Learner or monitored). The code does not open the coversheet. `LEP` stays on the shared map as English Learner. `ACD` and `ACO` are still filtered. Mapping them would collide with `CSG`, which already maps to Students with Disabilities (IEP), so that coversheet swap is still open. `SAFE_SCHOOLS_18-19.xlsx` has no `DEMO` column and no `DGROUP` sheet. The coversheet race and gender labels are the demographic source for this file. `etl/safe_schools_2018_19.py` rewrites two of those labels before the shared mapper: Native American/Alaska Native to `American Indian or Alaska Native`, and Hawaiian/Pacific Islander to `Hawaiian/PI`. `CSG` still maps to Students with Disabilities (IEP). This workbook has no `CSG` or `ACD` rows, so there is no swap to apply here. The per-workbook label read for other 2018-19 series is outside this change and is still not implemented. This is not the cross-module audit. Issue #76 is still open. Status above is unchanged.

## KDE guidance check

Verdict: no KDE guidance found. Flag only.

Not found: a KDE crosswalk that says the 2018-19 DEMO codes match, or do not match, the DGROUP labels.
