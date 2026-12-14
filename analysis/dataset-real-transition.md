# Real corpus of the sharding tests: specification

This document describes the DATASUS window on which the `results-cloud/sharding-real/` campaign ran (S1, S2 and S3, commit `d78a2bf`, from 2026-11-17 to 2026-11-19). Part 2 shows the same figures for the complete DATASUS corpus, for comparison.

Unless stated otherwise, the figures were computed on 2026-11-08 directly from the files in `dataset/MellowDB_experiments/` (`source_data/` and `semantic_operations/operations_cid9_cid10.csv`). Figures marked **measured** come from the campaign's result CSVs.

---

## Getting the data

The dataset, prepared for this MellowDB analysis, is available at:

> NEPOMUCENO, P. I. S.; BRAGHETTO, K. *Dataset for Evaluating Semantic Evolution Handling in MellowDB: Query Rewriting vs. Data Preprocessing*. Mendeley Data, V1, 2025. DOI: [10.17632/ytfdw568kk.1](https://doi.org/10.17632/ytfdw568kk.1).

The harness reads it from a fixed path relative to the repository root (`DATASET_ROOT` in `benchmarks/harness/corpus.py`):

```
dataset/
└── MellowDB_experiments/
    ├── source_data/                          # mortalidade_9_processed_<year>.csv, mortalidade_10_processed_<year>.csv
    └── semantic_operations/
        └── operations_cid9_cid10.csv
```

Extract the download into `dataset/` so that `dataset/MellowDB_experiments/source_data/` exists. The download also contains `first_experiment/`, `indexes_experiment/` and `initialization_experiment/`, which these benchmarks do not use.

The repository already tracks the part the `real_transition` benchmarks read: the 16 source files of 1988–2003 and `operations_cid9_cid10.csv`. That is enough to rerun S1, S2 and S3 on this corpus. The full download is needed only for `--corpus real`, which loads all 43 files.

---

## Part 1 — The window used in the tests (1988–2003)

### 1.1 How the window is defined

| Item | Value |
|---|---|
| Name in the harness | `--corpus real_transition` |
| Selection rule | files whose year (the last part of the name, after `_`) is between 1988 and 2003, inclusive (`TRANSITION_YEARS` in `benchmarks/harness/corpus.py`) |
| Why this window | Every `cid` operation is dated 1996-01-01, the switch from ICD-9 to ICD-10. The window is symmetric around that date (8 years before and 8 after) and is the closest to one third of the corpus. |
| Files | 16 of 43: 8 ICD-9 (1988–1995) and 8 ICD-10 (1996–2003) |
| Size on disk (CSV) | 142.4 MB (32.3% of the 440.9 MB of the full corpus) |
| Rows (records) | **1,988,581** (32.2% of the 6,179,083 of the full corpus) |
| ICD-9 rows | 856,480 (43.1%) |
| ICD-10 rows | 1,132,101 (56.9%) |
| Exact duplicate rows | 91. They are loaded as they are, without deduplication. |

### 1.2 Files

| Year | File | Revision | Rows | Bytes |
|---|---|---|---|---|
| 1988 | `mortalidade_9_processed_1988.csv` | ICD-9 | 101,700 | 7,397,194 |
| 1989 | `mortalidade_9_processed_1989.csv` | ICD-9 | 102,308 | 7,452,496 |
| 1990 | `mortalidade_9_processed_1990.csv` | ICD-9 | 102,907 | 7,490,493 |
| 1991 | `mortalidade_9_processed_1991.csv` | ICD-9 | 103,374 | 7,534,557 |
| 1992 | `mortalidade_9_processed_1992.csv` | ICD-9 | 106,305 | 7,747,840 |
| 1993 | `mortalidade_9_processed_1993.csv` | ICD-9 | 112,485 | 8,204,516 |
| 1994 | `mortalidade_9_processed_1994.csv` | ICD-9 | 113,137 | 8,256,494 |
| 1995 | `mortalidade_9_processed_1995.csv` | ICD-9 | 114,264 | 8,350,358 |
| 1996 | `mortalidade_10_processed_1996.csv` | ICD-10 | 125,995 | 8,881,604 |
| 1997 | `mortalidade_10_processed_1997.csv` | ICD-10 | 131,469 | 9,272,252 |
| 1998 | `mortalidade_10_processed_1998.csv` | ICD-10 | 134,959 | 9,529,095 |
| 1999 | `mortalidade_10_processed_1999.csv` | ICD-10 | 139,042 | 9,819,406 |
| 2000 | `mortalidade_10_processed_2000.csv` | ICD-10 | 143,687 | 10,156,897 |
| 2001 | `mortalidade_10_processed_2001.csv` | ICD-10 | 148,232 | 10,488,687 |
| 2002 | `mortalidade_10_processed_2002.csv` | ICD-10 | 152,408 | 10,789,316 |
| 2003 | `mortalidade_10_processed_2003.csv` | ICD-10 | 156,309 | 11,070,310 |
| **Total** | 16 files | | **1,988,581** | **142,441,515** |

The files have 101,700 to 156,309 rows (median 120,130). Rows per year grow 54% across the window.

### 1.3 Schema and fields

Each row aggregates the deaths (`ocorrencias`) of one municipality, in one year, for one cause group (`cid`). The CSV is comma-separated and has no empty value in any field.

| Field | Role in the tests | Distinct values | Most frequent value (% of rows) | Rows per value: median / mean | Most frequent ÷ mean |
|---|---|---|---|---|---|
| `UF` | data field that does not evolve; shard key `data` | 27 | SP (17.77%) | 39,163 / 73,651 | 4.80 |
| `municipio` | evolves (renamings); queried in S3 | 5,330 | SANTA LUZIA (0.11%) | 277 / 373 | 5.78 |
| `ano` | not used in the tests | 16 | 2003 (7.86%) | 120,130 / 124,286 | 1.26 |
| `RefDate` | the record's validity date (`valid_from`), always December 31 of the year | 16 | 2003-12-31 (7.86%) | 120,130 / 124,286 | 1.26 |
| `cid` | evolves (ICD-9 → ICD-10); shard key `evolved` | 249 (127 ICD-9, 122 ICD-10) | 070 Doenças cerebrovasculares (1.88%) | 5,260 / 7,986 | 4.67 |
| `ocorrencias` | measured value; not queried | 1,451 | 1 (46.4%) | — | — |

Other useful figures:
- There are 5,612 distinct (`UF`, `municipio`) pairs. The same municipality name appears in more than one state.
- `ocorrencias` adds up to 14,333,905 deaths: mean 7.21 per row, median 2, maximum 6,653.

Distribution of `UF`, which bounds the balance the `data` shard key can reach:

| UF | % of rows |
|---|---|
| SP | 17.77 |
| MG | 15.33 |
| RS | 9.19 |
| PR | 8.64 |
| BA | 7.09 |
| … | … |
| RR | 0.18 |
| AP | 0.17 |
| DF | 0.08 |

### 1.4 Semantic operations

The file `operations_cid9_cid10.csv` (separated by `;`, columns `from;to;type;valid_from;field`) has **220 rows**. The window uses the same file as the full corpus, unfiltered.

| Field | Type | Rows | Logical operations | Date |
|---|---|---|---|---|
| `cid` | translation | 64 | 64 | 1996-01-01 |
| `cid` | grouping | 41 | 20 (distinct targets) | 1996-01-01 |
| `cid` | ungrouping | 45 | 16 (distinct sources) | 1996-01-01 |
| **`cid` total** | | **150** | **100** | |
| `municipio` | translation (renaming) | 70 | 70 | from 1992-01-07 to 2021-02-18 |

The 70 `municipio` renamings split as follows:
- 13 are before 1996: all from 1992 to 1994, inside the window;
- 17 fall between 1996 and 2003;
- 40 are after 2003, outside the window. They still evolve the records dated before them.

### 1.5 How much of the operations the window covers

| Item | Window |
|---|---|
| Source codes (`from`) of the `cid` operations | 121 distinct. 119 exist in the ICD-9 files; 2 exist in no file (`01 Doenças infecciosas intestinais` and `25 Febre reumática e doença reumática do coração`). |
| ICD-9 sources present in the window | **118 of 119**. Only `030 Peste` is missing. |
| Target codes (`to`) of the `cid` operations | 117 distinct. 104 exist in the ICD-10 files; 13 are group labels that appear in no file (for example, `032-052 NEOPLASIAS`). |
| ICD-10 targets present in the window | **104 of 104**, all that exist in the data |
| ICD-9 codes in the window with no operation | 9 (for example, `06 Doenças venéreas` and `060 Sífilis`). These records do not evolve. |
| `municipio` renaming sources present | 64 of 70 |
| `municipio` renaming targets present | 28 of 70. Since 40 renamings are after 2003, the new name does not appear in the window yet. |

The comment on `TRANSITION_YEARS` in `corpus.py` says "116 of the 119 CID-9 source codes". The count made for this document gives 118 of 119.

### 1.6 How many records the operations reach

| Item | Rows | % |
|---|---|---|
| ICD-9 rows whose code is the source of an operation (they evolve forward) | 827,175 | 96.6% of ICD-9 rows |
| ICD-10 rows whose code is the target of an operation (found by queries on old codes) | 1,039,099 | 91.8% of ICD-10 rows |
| Rows with `cid` in a source or target | 1,866,274 | 93.8% |
| Rows with `cid` outside every operation | 122,307 | 6.2% |
| Rows with `municipio` in a renaming source or target | 24,273 | 1.2% |
| Rows reached by the 13 renamings before 1996 | 2,752 | 0.14% |

### 1.7 How the window becomes a collection in the tests (measured)

The collection is prepared in these steps (`build_real` in `corpus.py`):
1. **Insertion** of all 16 CSVs with `insert_many_by_csv`, using `RefDate` as the validity date (format `%Y-%m-%d`).
2. **Indexes** on `cid`, `municipio` and `UF`, created separately **before** the operations.
3. **Operations:**
   - **S1/S2:** only the 13 `municipio` renamings that precede the first `cid` operation go into the setup. The 150 rows of `cid` operations are deferred and applied together in the measurement, at the end of the version chain; that time is what S1 measures as `apply_s`. The 57 renamings from 1996 on are left out.
   - **S3:** all 220 operations go into the setup.

| Collection | Documents | Source of the figure |
|---|---|---|
| Records inserted | 1,988,581 | measured (`records`) |
| S1, processed collection before the `cid` operations | 1,991,213 (+2,632 written by the 13 renamings) | measured (`docs_before`) |
| S1, after the 150 `cid` operations | 3,602,889 | measured (`docs_after`) |
| S1, documents written by the `cid` operations | 1,611,676 (81% of the records), identical in all 54 rows | measured (`docs_written`) |
| S3 `preprocess`, after the 220 operations | 3,624,340 | measured (sum of `dist_before`) |
| S3 `rewrite` | 1,988,581 (`rewrite` materializes nothing) | measured |

**Query set (S3).** For each of the fields `cid`, `municipio` and `UF`, the harness draws up to 50 values with `random.Random(42)` among the collection's distinct values. That gives 50 `cid` queries, 50 `municipio` queries and 27 `UF` queries (every state), 127 in total. Each query is an equality on a single field. From the window's rows per value, a typical query returns:
- `cid`: ~5,300 records;
- `municipio`: ~280;
- `UF`: ~39,000 (up to ~353,000 for SP).

In the processed collection, these numbers grow with the copies.

**Setup times (measured, mean of the repetitions).**

| Step | `sh1` | `sh4` / `sh7` |
|---|---|---|
| Insertion, S1 (shard key `UF`, `cid` or `_id·ranged`) | 179–240 s | 186–1,073 s |
| Insertion, S1 with `_id·hashed` | 327 s | ~18,300 s (~5.1 h) on `sh4` and ~24,300 s (~6.7 h) on `sh7` |
| Operations in the S1 setup (13 renamings) | 2–6 s | 2–5 s |
| Insertion, S3 `preprocess` | 221 s | ~2,510–3,310 s |
| Operations in the S3 `preprocess` setup (220 operations) | 564 s | ~300–325 s |
| Operations in the S3 `rewrite` setup | 4 s | 4 s |

### 1.8 Campaign environment

| Item | Value |
|---|---|
| Cloud | GCP `us-central1-b` |
| Shards | `e2-highcpu-2` VMs (2 dedicated vCPUs, 2 GB of RAM), one per shard, with MongoDB 8.0.12 and a **0.5 GB WiredTiger cache per shard** |
| Control (`mongos`, config server and runner) | `e2-standard-4` VM (4 vCPUs, 15.6 GB) |
| Deployments | `sh1`, `sh4` and `sh7` (1, 4 and 7 shards) |
| Chunks | 1 MB. Balancer off, except in S2. |
| Repetitions | 3 per cell |
| S3 load | 6 clients, 10 s of warmup and 40 s of measurement |

The total cache grows with the number of shards: 0.5 GB on `sh1`, 2 GB on `sh4` and 3.5 GB on `sh7`.

---

## Part 2 — The complete DATASUS corpus, for comparison

### 2.1 Overview

| Item | Full corpus | Window (Part 1) | Window ÷ full |
|---|---|---|---|
| Years | 1979–2021 | 1988–2003 | 16 of 43 years |
| Files | 43 (17 ICD-9 from 1979 to 1995, 26 ICD-10 from 1996 to 2021) | 16 (8 + 8) | 37% |
| Size on disk (CSV) | 440.9 MB | 142.4 MB | 32.3% |
| Rows | **6,179,083** | 1,988,581 | 32.2% |
| ICD-9 rows | 1,712,742 (27.7%) | 856,480 (43.1%) | 50.0% |
| ICD-10 rows | 4,466,341 (72.3%) | 1,132,101 (56.9%) | 25.3% |
| Rows per file (min / median / max) | 87,881 / 143,687 / 209,908 | 101,700 / 120,130 / 156,309 | — |
| Exact duplicate rows | 231 | 91 | — |
| Sum of `ocorrencias` (deaths) | 43,411,625 | 14,333,905 | 33.0% |
| `ocorrencias` per row: mean / median / max | 7.03 / 2 / 24,223 | 7.21 / 2 / 6,653 | — |
| Rows with `ocorrencias` = 1 | 45.2% | 46.4% | — |

The window has **twice the share of ICD-9 rows**: 43% against 28%. The revision switch weighs much more in it than in the full corpus. That is why the `cid` operations reach a similar fraction of both corpora, even though the window is one third of the size.

Files outside the window:
- **1979–1987:** 9 ICD-9 files, from 87,881 to 100,056 rows each;
- **2004–2021:** 18 ICD-10 files, from 160,071 to 209,908 rows each.

### 2.2 Fields

| Field | Distinct, full | Distinct, window | Most frequent, full | Most frequent, window | Rows per value (median), full | Rows per value (median), window |
|---|---|---|---|---|---|---|
| `UF` | 27 | 27 | SP 16.14% | SP 17.77% | 132,597 | 39,163 |
| `municipio` | 5,382 | 5,330 | SANTA LUZIA 0.11% | SANTA LUZIA 0.11% | 893 | 277 |
| `ano` / `RefDate` | 43 | 16 | 2021 3.40% | 2003 7.86% | 143,687 | 120,130 |
| `cid` | 250 (128 ICD-9, 122 ICD-10) | 249 (127 ICD-9, 122 ICD-10) | 070 Doenças cerebrovasculares 2.12% | the same, 1.88% | 15,512 | 5,260 |
| `ocorrencias` | 2,274 | 1,451 | 1 (45.2%) | 1 (46.4%) | — | — |
| (`UF`, `municipio`) pairs | 5,671 | 5,612 | — | — | — | — |

Ratio between the most frequent value and the mean (the skew the shard key inherits):

| Field | Full | Window |
|---|---|---|
| `UF` | 4.36 | 4.80 |
| `municipio` | 5.89 | 5.78 |
| `cid` | 5.31 | 4.67 |

Distribution of `UF`:

| UF | % full | % window |
|---|---|---|
| SP | 16.14 | 17.77 |
| MG | 15.14 | 15.33 |
| RS | 8.47 | 9.19 |
| PR | 8.04 | 8.64 |
| BA | 7.64 | 7.09 |
| … | … | … |
| RR | 0.20 | 0.18 |
| AP | 0.19 | 0.17 |
| DF | 0.07 | 0.08 |

The window keeps almost all of the corpus vocabulary:
- all 27 states;
- 99% of the municipalities;
- the 122 ICD-10 codes and 127 of the 128 ICD-9 codes.

The difference is in the volume per value: each query returns about one third of the records it would return on the full corpus.

### 2.3 Operations and coverage

The operations file is the same, with 220 rows. The difference is in how much of the data they reach:

| Item | Full | Window |
|---|---|---|
| ICD-9 operation sources present in the data | 119 of 119 | 118 of 119 (`030 Peste` missing) |
| ICD-10 targets present in the data | 104 of 104 | 104 of 104 |
| ICD-9 rows with a source code | 1,657,775 (96.8% of ICD-9) | 827,175 (96.6%) |
| ICD-10 rows with a target code | 4,099,487 (91.8% of ICD-10) | 1,039,099 (91.8%) |
| Rows with `cid` in a source or target | 5,757,262 (93.2%) | 1,866,274 (93.8%) |
| Rows with `cid` outside every operation | 421,821 (6.8%) | 122,307 (6.2%) |
| `municipio` renamings within the corpus years | 70 of 70 | 30 of 70 (13 before 1996 and 17 between 1996 and 2003) |
| Renaming sources present | 64 of 70 | 64 of 70 |
| Renaming targets present | 69 of 70 | 28 of 70 |
| Rows with `municipio` in a renaming source or target | 76,060 (1.2%) | 24,273 (1.2%) |

### 2.4 Collection and costs on the full corpus

The full corpus was not measured. The table below gives, for the full corpus, only what can be computed from the files, plus one estimate marked as such.

| Item | Full | Window |
|---|---|---|
| Records inserted | 6,179,083 | 1,988,581 (measured) |
| Documents written by the 150 `cid` operations | not measured. If the window's ratio (0.81 document per record) held, it would be ~5.0 M. This is only an estimate: the ICD-9/ICD-10 proportion differs. | 1,611,676 (measured) |
| Documents after the `cid` operations | not measured | 3,602,889 (measured) |
| Typical query: `cid` / `municipio` / `UF` (median rows per value) | ~15,500 / ~890 / ~133,000 | ~5,300 / ~280 / ~39,000 |

---

## Comparison summary

| Dimension | The window relative to the full corpus |
|---|---|
| Volume | ~1/3 of the rows, bytes and deaths |
| Weight of the transition | larger: 43% of the rows in ICD-9, against 28% |
| Vocabulary (states, municipalities, ICD codes) | practically the same: 27/27, 5,330/5,382, 249/250 |
| `cid` operations | the same 150 rows; 118 of 119 sources present and the same fraction of rows reached (~93%) |
| `municipio` operations | the same 70, but only 30 fall in the window's years and only 28 targets appear |
| Shard key skew | similar: SP is the largest state (16–18%); `cid` and `municipio` have their most frequent value ~5× above the mean |
| Result per query | ~1/3 of the records per value |
