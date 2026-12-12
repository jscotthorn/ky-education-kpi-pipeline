# 0067 Load KYRC23 KSA republish-only groups and approve the datasets mirror additions

Status: relayed-unconfirmed

Decision source: Relayed by the Batch F-2 brief from Gremlin's chat, 11 Dec 2026, 7:19 PM ET. Archivist has not checked the quote verbatim. Repo comment: none.

## Question

Should the pipeline load Kentucky Summative Assessment student groups that exist only in the KYRC23 republish, and should the public `datasets` KYRC23 KSA files be added to the pinned mirror?

## What KDE changed

Nothing in this record is a new KDE notice. The files were already on the public `datasets` container.

`KYRC23_ASMT_Kentucky_Summative_Assessment.csv` is the 2022-23 grade republish. It publishes `Non-Foster` and `Non-Military`. `asmt_performance_by_grade_2023.csv` has neither label. After the shared demographic map those labels are `Non-Foster Care` and `Non-Military Dependent`.

`KYRC23_ACCT_Kentucky_Summative_Assessment.csv` is the 2022-23 accountability republish. Its extra label before the alias was `Non-Military`. [0062](0062-non-military-alias.md) stores that label as `Non-Military Dependent`, which `accountable_assessment_performance_2023.csv` already publishes. After that alias the accountability republish has no student group the registered file lacks. Some measure cells are blank on the republish where the registered file has `*`.

## Options considered

Skip both KYRC23 KSA files. Load either file in full. Load only grade-file student groups the registered 2023 grade file does not already write, leave the accountability republish unread, and add the public `datasets` copies to the pinned mirror for a Data Engineer rehash.

## Decision

11 December 2026, 7:19 PM ET. Scott's words (exact): "Approve loading KSA republish-only groups with the mirror additions and launch Batch F-2."

The public `datasets` KYRC23 KSA files, and the Data Engineer rehash of those mirror additions, are the subject of that sentence as this batch was asked. Those details are the batch brief's account of the question Scott answered. They are not extra words inside the quote.

This record does not choose a canonical school-code width. Existing 2023 grade rows keep the codes `asmt_performance_by_grade_2023.csv` publishes. Rows loaded from the grade republish keep the codes that file publishes. Issue #61 is the later ID normalization.

## Who decided and how we know

The Batch F-2 brief relayed this as Scott's answer in Gremlin's chat, 11 Dec 2026, 7:19 PM ET. Archivist has not checked the quote verbatim against the transcript. Scott has not stated it in the repo. Repo comment: none.

## Why

Scott approved the load and the mirror additions. Reason beyond that approval: not documented.

## Links

- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/95 (still open)
- [0043](0043-kyrc23-republish-only-groups.md)
- [0062](0062-non-military-alias.md)
- `notes/120--non-military-alias-and-kyrc23-republish-audit.md`
- `notes/125--kyrc23-ksa-republish-only-groups.md`
- `config/kde_sources.yaml` `kentucky_summative_assessment`
- `etl/kentucky_summative_assessment.py`

## Code check

Matches this record for the KSA grade load. `KYRC23_ASMT_Kentucky_Summative_Assessment.csv` is registered on `url: kyrc25`, which is the public `datasets` container. The parser writes only student groups `asmt_performance_by_grade_2023.csv` does not already write. `KYRC23_ACCT_Kentucky_Summative_Assessment.csv` stays unregistered and `accepts_data_file` still skips that name. Kindergarten and the other modules in the audit still skip their KYRC23 republishes. That remainder is [0043](0043-kyrc23-republish-only-groups.md), whose status is not changed here.

The mirror additions are approved here and are not applied by this repository. The paths are `datasets/2023/KYRC23_ASMT_Kentucky_Summative_Assessment.csv` and `datasets/2023/KYRC23_ACCT_Kentucky_Summative_Assessment.csv`. Hashes and the fetch time are in `notes/125--kyrc23-ksa-republish-only-groups.md`. Data Engineer Round-1 review matched those bytes on fresh `datasets` and `datasetsuat6051276` downloads. This record does not edit the mirror.

## KDE guidance check

Verdict: no KDE guidance found. Flag only.

Not found: a KDE statement that says to load only the groups unique to a republish, or that names these two `datasets` objects as the copies to pin.
