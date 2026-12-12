# DNNNN Pin the public datasets KYRC23 kindergarten composite

Status: accepted

Decision source: Scott, chat answer in Gremlin's chat, 11 December 2026, 7:19 PM ET. Repo comment: none.

## Question

`KYRC23_ASMT_Kindergarten_Screen_Composite.csv` is the republish that holds the kindergarten groups record 0043 loads. Should that public `datasets` file be added to the pinned mirror?

## What KDE changed

The file republishes school year 2022-23. `datasets` and `datasetsuat6051276` serve the same bytes. `datasets` was last modified Thu, 14 May 2026 19:11:26 GMT. UAT was last modified Tue, 06 Oct 2026 20:27:30 GMT. UAT publishes Content-MD5 `FE/YKv7Op3IkctggUULbbQ==`, which is md5 `144fd82afecea7722472d8205142db6d`. `datasets` does not publish Content-MD5. The GET of both copies on 11 December 2026 matched that md5 and sha256 `61f6e9aa24b7ffc4e87156a4879eef6ee7cbe6dd6b93c4f03a32e1e665c484e2`. Size 12,186,049 bytes.

## Options considered

Leave the file off the pinned mirror, pin the UAT copy, or pin the public `datasets` copy.

## Decision

11 December 2026, 7:19 PM ET. Scott's words (exact): "Approve the KYRC23 kindergarten mirror addition and launch Batch I."

This record is the mirror pin. Loading only the groups the annual file lacks is record 0043. Other modules that skip a KYRC23 republish are not this record.

## Who decided and how we know

Scott, chat answer in Gremlin's chat, 11 December 2026, 7:19 PM ET. The batch brief for this change quotes that answer and labels the source `Repo comment: none`. This file does not add an Archivist verification line the brief does not contain.

## Why

Scott approved the mirror addition. Reason beyond that approval: not documented. The bytes match the UAT object, so the pin is the public copy of the same file. Record 0052 keeps the latest public file after the review window unless it is visibly broken. These two copies are the same bytes.

## Links

- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/95 (still open)
- [0043](0043-kyrc23-republish-only-groups.md)
- [0052](0052-republish-supersedes-earlier.md)
- `config/kde_sources.yaml` (`url: kyrc_datasets`)
- `notes/121--kindergarten-readiness-suppression-and-kyrc23.md`
- Source: `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC23_ASMT_Kindergarten_Screen_Composite.csv`
- Mirror path: `datasets/2023/KYRC23_ASMT_Kindergarten_Screen_Composite.csv`

## Code check

The yaml pins `url: kyrc_datasets` for `KYRC23_ASMT_Kindergarten_Screen_Composite.csv`. This repository does not write the dashboard mirror. `dashregen/bin/stage_raw_strict.py` has to stage `datasets/2023/KYRC23_ASMT_Kindergarten_Screen_Composite.csv` from that pin. The kindergarten parser loads only the three groups record 0043 names. It does not replace a key the annual file already supplies.

## KDE guidance check

Verdict: no KDE guidance found. Flag only.

Not found: a KDE statement that this pipeline must pin the `datasets` copy of the kindergarten republish, or that it must pin the UAT copy instead.
