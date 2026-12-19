# 0069 Adopt the 7 December 2026 KYRC26 republish, except the English Learners file

Status: relayed-unconfirmed

Decision source: Relayed by Gremlin of Scott Horn's 18 December 2026 approval of selective Dec 7 adoption excluding EL #147. Archivist has not checked a verbatim quote. Repo comment: none.

## Question

KDE re-uploaded public KYRC26 files on 7 December 2026. [0052](0052-republish-supersedes-earlier.md) uses the latest public file after the review window unless that copy is visibly broken. Which of those files should this pipeline adopt, and which file stays on the October / `b1` copy?

## What KDE changed

KDE re-uploaded 36 of 48 public `datasets/2026` files on 7 December 2026, about 5:03–5:04 PM ET. Twenty-seven of those files are in scope for strict staging. Twenty files have content changes. One of those twenty is `KYRC26_ACCT_English_Learners_Progress_Proficiency_Rate.csv`. The other 19 content-changed files, plus 7 files whose rows were reordered, are the 26 clean in-scope files this record adopts.

On 18 December 2026 (ET) this workspace's HEAD of all 97 inventory names in `tests/fixtures/kyrc26_files.yaml` returned Last-Modified Mon, 07 Dec 2026 22:03:37–22:04:52 GMT. That stamp is later than the 36-of-48 content-change count above. The adoption scope stays the 26 clean in-scope files.

Hashes measured on this workspace's 18 December 2026 (ET) download of the adopted files that the five end-to-end constants cover:

- `KYRC26_CTE_Career_Readiness_Indicators.csv`: 49,457 bytes, 397 rows, sha256 `98c2b13d0820a8fe5fd8b910f14964b353823092bac68bc20365f82f60ef1a79`. Stars 580. State All Students: 49,773 graduates, 18,308 industry certifications, 5,165 work-based learning.
- `KYRC26_EDOP_Advanced_Courses_Participation_and_Performance.csv`: 877,026 bytes, 5,958 rows, sha256 `4d86f2b35487531ba03e86146596474b1045d8aa8009f4bc9b39a8a7e8b08cfa`. State All Students IB: 1,006 enrolled, 937 completers, 272 tested, 166 qualifying. Tates Creek High `165105`: 156 / 150 / 69 / 48.
- `KYRC26_EDOP_Advanced_Courses_Offered.csv`: 798,847 bytes, sha256 `740e14f0d4fa4ef6d63ffd8b37db192047be0206621f2984b0bd8ead0a7a9561`. State IB All Enrollments: 555 tested, 316 qualifying.
- `KYRC26_OVW_Advanced_Coursework.csv`: 701,577 bytes, 3,942 rows, sha256 `dc3ba52d120f073d8322a8d641f86d766aad79125d1e903610c2d8e042df163d`. `School Year` `20252026`. `Collected School Year` `20232024` on every row, stored as KPI year 2024.
- Climate index and precautionary files write 495,731 KPI rows. The 2026 state All Students climate / safety cells stay elementary 80.0 / 74.8, middle 71.3 / 65.5, and high 68.6 / 64.0.
- KYRC26 KSA writes 3,420,131 KPI rows, of which 1,457,095 are suppressed.

The excluded English Learners file on the live `datasets` and UAT objects is 1,344,584 bytes, 8,844 rows, sha256 `bd8d8753f2b1dae7ec2c9d697166a0dbd26c099f014f5b8e3caa39f7254f1924`. The October / `b1` copy is sha256 `5d1d4de0…` and 19,316 rows. That October copy is not on live KDE and was not found on the Wayback Machine from this workspace.

Issue comments on 12 December 2026 record the same career, IB, and behavior-file hashes against the pinned mirror `dashregen/mirror-2026-11-27-b1`.

## Options considered

Adopt every Dec 7 file, including the English Learners file. Keep every KYRC26 file on the October / `b1` copy. Or adopt the 26 clean in-scope Dec 7 files and keep `KYRC26_ACCT_English_Learners_Progress_Proficiency_Rate.csv` on the October / `b1` copy under issue #147.

## Decision

18 December 2026. Scott Horn approved selective Dec 7 adoption excluding the English Learners file under issue #147.

Adopt the 26 clean in-scope Dec 7, 2026 `datasets/2026` files: 19 content changes plus 7 reorders. That adoption stores the corrected IB tested and qualifying counts and closes issue #78. It also stores the Dec 7 behavior type file, which removes the 801 type-Total versus location-Total mismatches in issue #101 part 2. Issue #101 part 1, the state behavior total below the district sum, remains. Issue #94 remains: career state, district-sum, and school-sum totals still do not reconcile, after the published 2026 figures moved.

Keep `KYRC26_ACCT_English_Learners_Progress_Proficiency_Rate.csv` pinned on the October / `b1` copy (sha256 `5d1d4de0…`, 19,316 rows) under issue #147. The Dec 7 copy dropped 952 of 1,756 school/district blocks, including 334 blocks with published numbers, and 44 Fayette rows across Ashland Elementary, Clays Mill Elementary, and Scapa at Bluegrass. That drop is treated as visibly broken under [0052](0052-republish-supersedes-earlier.md).

[0032](0032-ib-tested-counts-2026.md) still stands: keep the published 2026 IB tested counts, and leave the derived 2026 `ib_qualifying_score_rate` unstored. The published counts are now 272 tested and 166 qualifying, not 42 and 42.

Pull request #148 kept the five end-to-end constants on the `b1` values so that pull request stayed on issue #61. This record moves those constants to the adopted Dec 7 files.

## Who decided and how we know

Decision source: Relayed by Gremlin of Scott Horn's 18 December 2026 approval of selective Dec 7 adoption excluding EL #147. Archivist has not checked a verbatim quote. The status stays `relayed-unconfirmed` until a repo Decision comment is added or Archivist checks the quote.

Repo comment: none

## Why

[0052](0052-republish-supersedes-earlier.md) takes the latest public file after the review window unless that copy is visibly broken. The 26 files are later public copies and are not treated as visibly broken. The English Learners copy dropped published school and district blocks, including Fayette schools that the October copy still publishes, so that file stays on the October / `b1` copy. Issue #78's 12 December 2026 comment said the issue could close after the Dec 7 files were adopted.

## Links

- [0052](0052-republish-supersedes-earlier.md)
- [0032](0032-ib-tested-counts-2026.md)
- [kde-republishes.md](kde-republishes.md) row R30
- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/78
- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/147
- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/101
- Issue https://github.com/jscotthorn/ky-education-kpi-pipeline/issues/94
- Pull request https://github.com/jscotthorn/ky-education-kpi-pipeline/pull/148
- `notes/127--kyrc26-dec7-republish.md`

## Code check

No ETL parser logic change. The five end-to-end constants move to the Dec 7 public files. Fixture-based unit tests stay on the committed October excerpts. English Learners test expectations stay on the October / `b1` copy. `etl/advanced_coursework.py` comments now say the KYRC26 overview is the 2023-24 collection stored as 2024.

`config/kde_sources.yaml` still registers `KYRC26_ACCT_English_Learners_Progress_Proficiency_Rate.csv` on `url: kyrc26`. The only yaml edit is the KYRC26 overview comment: CRDC 2023-24, stored as KPI year 2024. A live download of the English Learners name currently returns the Dec 7 8,844-row object. The October / `b1` bytes are not on live KDE.

`scripts/generate_report_drafts.py` is not edited. [0002](0002-report-scripts-out-of-scope.md).

## KDE guidance check

Verdict: no KDE guidance found. Flag only.

Not found: a KDE notice that names the 7 December 2026 KYRC26 re-upload, or a statement that the English Learners file's dropped school and district blocks were intentional.
