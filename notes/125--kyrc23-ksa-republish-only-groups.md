# 125 - KYRC23 KSA republish-only groups

Batch F-2. `kentucky_summative_assessment` now writes the student groups that exist only on the KYRC23 grade republish. The base is `feature/2025-26-kyrc26` at `15214f1c66f7184ef4adf176dfa07ecfa6d9d7f6`. `develop` and `master` are not touched.

Record 0043 says to load groups that exist solely in a KYRC23 republish and to leave keys the original file already supplies. The F-1 audit in `notes/120--non-military-alias-and-kyrc23-republish-audit.md` found those groups on the grade file only. After the Non-Military alias, the accountability republish has no such group. This note loads the grade groups. It does not load the accountability republish.

## What is loaded

`KYRC23_ASMT_Kentucky_Summative_Assessment.csv` is registered on `url: kyrc25` (the public `datasets` container). The parser reads `asmt_performance_by_grade_2023.csv` first and records the student groups that file stores. The republish then keeps only the other groups. On this run those groups are `Non-Foster Care` (published `Non-Foster`) and `Non-Military Dependent` (published `Non-Military`). A group the 2023 grade file already wrote is dropped even when the republish uses a different school code for the same school. Without the 2023 grade file in the run, the republish is not written.

`KYRC23_ACCT_Kentucky_Summative_Assessment.csv` stays unregistered. `accepts_data_file` still skips that name. Loading it would not add a group, and some of its blanks replace stars the registered accountability file keeps.

Values stay as KDE publishes them. A `*` is value NA with `suppressed` Y. A blank cell is omitted. A published `0` is kept. No new metric is computed.

School codes are not normalized. The historical 2023 grade file publishes district totals as `165` and the state as district `State`, school `999`, name `---State Total---`. The republish publishes district totals as `165000` and the state as district `All Districts`, school `999000`, name `All Schools`, which this parser stores as `---District Total---`. The new groups keep the republish codes. The groups the 2023 file already had keep the historical codes. Issue #61 is the later ID pass.

## Mirror rehash

Fetched from the public `datasets` container on 11 Dec 2026. The grade file was fetched again by `data/prepare_kde_data.py` at 7:28:31 PM ET. The second copy has the same size and the same hashes.

| File | URL | Bytes | MD5 | SHA256 | Fetch (ET) | Mirror path |
| --- | --- | --- | --- | --- | --- | --- |
| `KYRC23_ASMT_Kentucky_Summative_Assessment.csv` | `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC23_ASMT_Kentucky_Summative_Assessment.csv` | 93,205,215 | `5ed039814372926f96dea829bd301339` | `28f161a3a6696ee875596ddc6ba68831628bd28606cf35ff871f807f0899c42d` | 7:24:28–7:24:30 PM | `datasets/2023/KYRC23_ASMT_Kentucky_Summative_Assessment.csv` |
| `KYRC23_ACCT_Kentucky_Summative_Assessment.csv` | `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC23_ACCT_Kentucky_Summative_Assessment.csv` | 47,926,483 | `c90a58f70c5e1c251ba81c7d4ff9de09` | `cac0f7c7398d68f5952c0cda1495deb2a21293585d98080e58e190659730541b` | 7:24:27–7:24:28 PM | `datasets/2023/KYRC23_ACCT_Kentucky_Summative_Assessment.csv` |

The grade file is the file the ETL newly reads. The accountability file is the other KSA object in the approved mirror addition. The parser does not read it. This repository does not edit the mirror. Data Engineer Round-1 review, on fresh `datasets` and `datasetsuat6051276` downloads, matched these bytes: `KYRC23_ASMT` 93,205,215 bytes, md5 `5ed039814372926f96dea829bd301339`; `KYRC23_ACCT` 47,926,483 bytes, md5 `c90a58f70c5e1c251ba81c7d4ff9de09`.

## Full-file comparison

The registered KSA files plus the grade republish were parsed twice. The first run used the module at `15214f1c66f7184ef4adf176dfa07ecfa6d9d7f6`, which skips both KYRC23 names. The second run used this change. Every KPI column except `last_updated` was hashed. The key is `(district, school_id, school_name, year, student_group, metric)`.

| Check | Result |
| --- | --- |
| Baseline rows | 29,944,434 |
| Rows unchanged | 29,944,434 |
| Rows whose stored fields changed | 0 |
| Baseline keys absent from the new file | 0 |
| Added rows | 183,240 |
| Duplicate keys in the new file | 0 |
| Added year | 2023 only |
| Added groups | `Non-Foster Care` 91,055; `Non-Military Dependent` 92,185 |
| Added source | `KYRC23_ASMT_Kentucky_Summative_Assessment.csv` only |

2023 goes from 4,238,184 rows and 2,531,235 suppressed to 4,421,424 rows and 2,565,840 suppressed. The 183,240 added rows are 148,635 published numbers and 34,605 stars. That split matches the F-1 audit's nonblank and numeric counts for these two groups. 2018, 2019, 2021, 2022, 2024, 2025, and 2026 row counts and suppressed counts match the first run.

Peak RSS on the new run was 281,680 KB (`ru_maxrss`), which the module logged as 275.1 MB. The first run was 281,676 KB. Both are under 4 GB.

The end-to-end constants for 2026 stay the pinned mirror `b1` values: 3,419,707 rows and 1,456,755 suppressed. Live KDE re-uploaded KYRC26 on 7 Dec 2026. That unpinned object writes 3,420,131 rows and 1,457,095 suppressed. This change does not move 2026. Refreshing that re-upload is separate from this load.

## Fayette County 2023

Added keys with `district == 'Fayette County'` and `year >= 2021`: 6,670, all year 2023. `Non-Foster Care` 3,335 and `Non-Military Dependent` 3,335. No other year gained a Fayette key.

Dashboard metrics inside that list:

| Metric | Non-Foster Care | Non-Military Dependent |
| --- | --- | --- |
| `kentucky_summative_assessment_reading_proficient_distinguished_rate_grade_3` | 40 | 40 |
| `kentucky_summative_assessment_math_proficient_distinguished_rate_grade_8` | 20 | 20 |

The 6,670 keys are `notes/flags/kyrc23-ksa-fayette-2023-added-keys.csv`. District grade 3 reading proficient/distinguished is school `165000`, name `---District Total---`, 50 for both groups. District grade 8 math proficient/distinguished is the same school, 38 for both groups. Tates Creek Elementary `165095` grade 3 reading proficient/distinguished is 43 for `Non-Foster Care` and 44 for `Non-Military Dependent`.

State rows for these groups are not Fayette rows. They are district `All Districts`, school `999000`. Grade 3 reading proficient/distinguished is 47 and 46. Grade 8 math is 36 and 36. Adair County district `001000` grade 3 reading is 37 and 37.

## Anchors that do not move

`asmt_performance_by_grade_2023.csv` still supplies All Students. The republish's All Students rows are not stored, including where the republish leaves a cell blank and the 2023 file has `*`.

| Anchor | School | Group | Value |
| --- | --- | --- | --- |
| State grade 3 reading proficient/distinguished | `999`, district `State`, `---State Total---` | All Students | 46 |
| Adair County district grade 3 reading | `001` | All Students | 37 |
| Fayette County district grade 3 reading | `165` | All Students | 50 |
| Fayette County district grade 8 math | `165` | All Students | 38 |
| The Brook-Dupont grade 3 reading | `275019` | All Students | star, suppressed Y |

The Brook-Dupont republish row is blank. The stored row stays the 2023 star.

## Fixtures

`tests/fixtures/kentucky_summative_assessment/kyrc23_asmt_republish_only.csv`, `grade_2023_unchanged_anchor.csv`, and `accountable_2023_non_foster_care.csv` are verbatim source rows. The test names the file, the row number, and the URL. The accountability fixture is one `Non-Foster Care` row from `accountable_assessment_performance_2023.csv` (file row 75423, Fayette County district, elementary reading). The unit test writes the KYRC23 grade file first. A group remembered from the accountability file must not drop the grade republish, and the 2023 grade file is still read before the republish.
