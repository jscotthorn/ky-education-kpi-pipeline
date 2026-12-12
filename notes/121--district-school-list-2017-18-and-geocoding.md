# 121 District school list 2017-18 and geocoding

Issues #98 and #99. The 2017-18 district and school list is registered. Email is not invented. The state directory row is not geocoded. A repeated school code is kept only when the copies agree on stored fields. The co-op fill is covered by a test that fails if that branch is removed.

Compared with the base code at `15214f1c66f7184ef4adf176dfa07ecfa6d9d7f6`, on the same raw files. `last_updated` is ignored.

| KPI year | Added | Removed | Changed |
| --- | --- | --- | --- |
| 2018 | 24,938 | 0 | 0 |
| 2019 | 0 | 0 | 0 |
| 2020 | 0 | 0 | 0 |
| 2021 | 0 | 0 | 0 |
| 2022 | 0 | 0 | 0 |
| 2023 | 0 | 0 | 0 |
| 2024 | 0 | 0 | 0 |
| 2025 | 0 | 0 | 0 |
| 2026 | 0 | 0 | 0 |

2019 through 2026 are the previous 201,105 rows. 2018 is new. The full file is 226,043 rows. Duplicate keys on `(district, school_id, school_name, year, student_group, metric)`: 0. Every row is `suppressed` N. There is no `*` in the 2017-18 file.

## 2017-18

`DISTRICT_SCHOOL_LIST_17-18.xlsx` is school year `20172018`, stored as 2018. 1,644 data rows. 177 district totals are skipped. 1,467 schools are stored. 1,466 of them have 17 metrics. Corbin Preschool `133016` has 16. Its high grade is the published word `Entry`, which is not a number and is not stored as 0. School type is A4 and Title I is Not a Title 1 School.

The coversheet does not list EMAIL. The DATA sheet has no EMAIL column. The 2018-19 coversheet lists EMAIL, and that DATA sheet also has no EMAIL column. Email is not a metric. Nothing is copied from a later year.

The state row is district `State`, school `---State Total---`, school id `999`, latitude 38.184805, longitude -84.848799. School type and Title I are blank in the file. The existing dummy encoding stores those blanks as zeros, the same way later state rows do. Those zeros are not removed. School id `999` is not padded. The Fayette district total is school code `165` and school name `---District Total---`. It is skipped. It is not rewritten as `165000`.

Anchors, all `suppressed` N, student group All Students:

| Row | School id | What is stored |
| --- | --- | --- |
| State | `999` | latitude 38.184805, longitude -84.848799, grades -1 and 12, co-op blank |
| Adair County High School | `001010` | latitude 37.107858, longitude -85.328527, grades 9 and 12, type A1, Title I schoolwide 1, `GRREC` / `902` |
| Bryan Station High School | `165170` | Fayette County, latitude 38.067239, longitude -84.456803, grades 9 and 12, Title I schoolwide 1, `CKEC` / `901` |

Bryan Station's latitude is 38.067239 in 2019 through 2026 as well.

13 school codes are in 2018 and not in 2019: `061032` Breathitt Residential Treatment Center, `061390` Sebastian Middle School, `101015` iLead Academy, `143040` Hogsett Elementary School, `143060` Toliver Elementary School, `143110` Jennie Rogers Elementary School, `275039` Jaeger Preschool, `275916` Westport TAPP, `435015` Montgomery County Early Learning Center, `435020` Montgomery County Intermediate School, `525045` Scott County Ninth Grade School, `561015` Trimble County Middle School, `561030` Trimble County High School. 2019 has 25 school codes that are not in 2018.

There is no Fayette virtual school in the 2017-18 file. `165645` is not in it.

## FCPS Virtual Academy and blank coordinates

`165645` is FCPS Virtual Academy, district Fayette County. It is not one of the blank-coordinate rows.

| Year | In the file | Coordinates | Type | Title I |
| --- | --- | --- | --- | --- |
| 2018 | no | | | |
| 2019 | no | | | |
| 2020 | no | | | |
| 2021 | yes | 38.036167, -84.485275 | A5 | Not a Title 1 School |
| 2022 | yes | 38.036167, -84.485275 | A5 | Not a Title 1 School |
| 2023 | yes | 38.036167, -84.485275 | A5 | Not a Title 1 School |
| 2024 | no | | | |
| 2025 | no | | | |
| 2026 | no | | | |

`school_type_a5` is 1 and the three Title I indicators are 0 in 2021, 2022, and 2023. The school is absent later because the file does not list it, not because a coordinate is blank.

Fayette County, `district == 'Fayette County'`, year >= 2021: 7,369 rows before and after. Added 0. Removed 0. Changed 0.

A blank coordinate still skips the whole row. School type, Title I, and grades on that row are not stored. Issue #99 asks whether to keep them. This pass does not add those metrics. Adding them would change 2019-2026. No Scott decision says to add them, and record 0054 says a methodological problem is reported rather than changed. The seven blank-coordinate schools in KYRC25 are Kentucky Virtual Academy `132035`, Cardinal Virtual Academy `121015`, HCS Virtual Academy `231035`, Liberty Academy `465035`, Rowan Academy `515010`, Todd County Virtual Academy `551023`, and Woodford Virtual Learning Academy `601055`. KYRC26's seven are `132035`, `231035`, Madison County Virtual Academy `365025`, `465035`, `515010`, Cultivate Virtual Learning Academy `531025`, and `551023`. KYRC24 has four, school year `20232024`, each type A8 and Title I Not a Title 1 School: Cardinal Virtual Academy `121015` (Clark County), Kentucky Virtual Academy `132035` (Cloverport Independent), HCS Virtual Academy `231035` (Hardin County), and Todd County Virtual Academy `551023` (Todd County). None of these schools are Fayette County. 2020 has 14 blank-coordinate schools, including Brenda Cowan Elementary `165531` in Fayette County. That year is outside the Fayette window above. Those rows stay omitted.

The state row still gets the all-zero school-type and Title I indicators when those source cells are blank. Removing the zeros would drop stored metrics. They stay. KYRC25 NCES ids in scientific notation stay as published (1,435 cells). They are not recovered from another year.

## Geocoding

`load_school_locations` drops the state directory row before a coordinate is sent to the Census API. The labels are district `State` or `---State---`, school `---State Total---` or `---State---`, and school id `999` or `999000`. Ninth District Elementary is not that row. FCPS Virtual Academy is not that row.

## Duplicate copies and the co-op fill

KYRC24 lists Knott County Area Technology Center `777125` twice. Stored fields match. The contact names are Angel Mobley and Steven Mobley. The first row is kept, and the contact difference is logged. A second copy that disagrees on a stored field, such as latitude, raises. 2024 stays 25,212 rows.

A file with both `Co-Op` and `CO-OP` keeps one column. A blank first spelling is filled from the second. A value already in the first spelling is kept. Real files have one spelling. The test uses Camp Taylor's published `GLEC` / `909` on the second spelling only, and Adair's published `GRREC` / `902` on the first spelling only.

## KYRC24 datasets copy

The registered file stays the historical copy. The datasets copy is not loaded. Mason County Career Magnet `391135` moves from district `391` Mason County, county `078` MASON, to district `777` Kentucky Tech System, county `037` FRANKLIN. That school's contact name and address are the same on both copies. The datasets copy also fills 170 blank co-op cells with `GLEC`, changes 21 other contact names, and changes 2 addresses: Ashland Independent `012000` and Boonesborough Elementary `365008`. Coordinates, school type, Title I, and grades match. Exclusive keys: 0.

## Files read

Fetched 11 December 2026, 7:21 PM ET. Mirror path is `<container>/<year>/<file>` with the KPI year.

| File | URL | Bytes | md5 | sha256 | Last-Modified | Mirror path |
| --- | --- | --- | --- | --- | --- | --- |
| `DISTRICT_SCHOOL_LIST_17-18.xlsx` | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/DISTRICT_SCHOOL_LIST_17-18.xlsx` | 449,178 | `fd015244af769012aeede4b926adc447` | `23a4445c16063b9e54cfda0295f5a50038765932574f9e1f2f64e9398a3e24fd` | Mon, 21 Sep 2026 23:23:29 GMT | `HistoricalDatasets/2018/DISTRICT_SCHOOL_LIST_17-18.xlsx` |
| `DISTRICT_SCHOOL_LIST_18-19.xlsx` | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/DISTRICT_SCHOOL_LIST_18-19.xlsx` | 448,035 | `032a9ce721f49b575ef8da16551d70ea` | `edcac16695ef4931375156af2861648ae85f941dc048b086d099eb2a4f7f218b` | Sat, 19 Sep 2026 14:08:18 GMT | `HistoricalDatasets/2019/DISTRICT_SCHOOL_LIST_18-19.xlsx` |
| `district_school_list_2020.csv` | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/district_school_list_2020.csv` | 431,752 | `a727b0a2f7abb97ef41b688a955c6b0b` | `f8328d533d8a08cf3e03855ce93e7c273c72fa7efef106870b0092b6949a0a7c` | Fri, 09 Feb 2024 20:55:00 GMT | `HistoricalDatasets/2020/district_school_list_2020.csv` |
| `district_school_list_2021.csv` | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/district_school_list_2021.csv` | 432,131 | `e46923008c34054da65f52ce4573f04e` | `2a7e2116c2f71627d11c457f2a7839dfc064cdd4aee8acf5a989eb2fdca07444` | Fri, 09 Feb 2024 17:49:14 GMT | `HistoricalDatasets/2021/district_school_list_2021.csv` |
| `district_school_list_2022.csv` | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/district_school_list_2022.csv` | 432,182 | `f21f8de83ab9ddbb5931dab583c3ff7f` | `da300c4280651278f2b39380fd7f1e829c1951df4e095e041c2f1cbb8a1c532b` | Thu, 08 Feb 2024 19:30:55 GMT | `HistoricalDatasets/2022/district_school_list_2022.csv` |
| `district_school_list_2023.csv` | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/district_school_list_2023.csv` | 433,357 | `706e972e8919d1e417752852168bbdd9` | `f809f992d850668e6843a1b67e15fe2d85b5d97337f5669ce9da788486bf5395` | Wed, 07 Feb 2024 16:33:37 GMT | `HistoricalDatasets/2023/district_school_list_2023.csv` |
| `KYRC24_OVW_District_School_List.csv` | `https://www.education.ky.gov/Open-House/data/HistoricalDatasets/KYRC24_OVW_District_School_List.csv` | 427,552 | `56d9530120fee1f804715ef876172995` | `d74cf098b19b2b47f597ac497f16158bf5d2b9b6fb2da89457c39aa417603a24` | Wed, 28 May 2025 23:28:31 GMT | `HistoricalDatasets/2024/KYRC24_OVW_District_School_List.csv` |
| datasets copy, not loaded | `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC24_OVW_District_School_List.csv` | 428,203 | `5207ebcaccec3891eab294adcab2adeb` | `90d38511f17b2dad90d15783586e7e7530201f6cac5abf0beb2ffef539e971bb` | Thu, 14 May 2026 19:11:30 GMT | `datasets/2024/KYRC24_OVW_District_School_List.csv` |
| `KYRC25_OVW_District_School_List.csv` | `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC25_OVW_District_School_List.csv` | 426,626 | `8fc82663dff3c22e382b7433db53034f` | `467a9109dca3909ebbbfd59be7c3971fff23d9c6538ffb14562f38634a5eae01` | Fri, 09 Oct 2026 19:40:57 GMT | `datasets/2025/KYRC25_OVW_District_School_List.csv` |
| `KYRC26_OVW_District_School_List.csv` | `https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC26_OVW_District_School_List.csv` | 426,339 | `c10799c0c3d21e7f90676654f40cedb1` | `a92b91ac82dc5b79910cd36134e9447028a408a59426300153432a0f9300034e` | Mon, 07 Dec 2026 22:03:37 GMT | `datasets/2026/KYRC26_OVW_District_School_List.csv` |

KYRC25 Content-MD5 is `j8gmY9/zwi44K3Qz21MDTw==`. KYRC26 Content-MD5 is `wQeZwMPSHn+QZ2ZU9AztsQ==`. KYRC26 Last-Modified on this fetch is Mon, 07 Dec 2026 22:03:37 GMT. The md5 and sha256 match the 4 November 2026 datasets object in record 0060. The base parser on these bytes still writes 25,118 rows. This pass does not swap that file.

Fetch start for the 2017-18 file was 11 December 2026, 7:21:23 PM ET. The last file finished at 7:21:29 PM ET.
