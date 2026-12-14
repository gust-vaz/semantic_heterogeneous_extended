# Semantic Heterogeneous Database (MellowDB)

A prototype middleware for managing **semantic evolution** in databases, built on top of
MongoDB. It accompanies the paper *"Managing semantic evolution in databases: From theory to
implementation"* (FGCS 2026), and this repository extends it to replica sets and sharded
clusters.

MellowDB lets you query a semantically heterogeneous collection transparently: records from
different periods that used different terminologies are reconciled automatically, either at
query time or at insertion time, depending on the chosen strategy.

---

## Concepts

**Semantic evolution.** The meaning of a value changes over time: a city is renamed, or a
disease classification moves from CID-9 to CID-10. Each change is a **semantic operation**
with a validity date:

| Operation | Shape | Example |
|---|---|---|
| translation | 1 → 1 | a municipality renamed |
| grouping | N → 1 | several CID-9 codes merged into one CID-10 code |
| ungrouping | 1 → N | one CID-9 code split into several CID-10 codes |

The operations form a **version chain**, and every record carries the date from which it is
valid. A query for a current value also finds the records stored under the older values it
evolved from.

**Two strategies.**

| Strategy | Handles evolution at | Pays | Best for |
|---|---|---|---|
| **`preprocess`** | operation time (eager): evolved copies are materialized in a processed collection | storage and the cost of applying each operation | read-heavy workloads |
| **`rewrite`** | query time (lazy): queries are expanded along the version chain | every query | write-heavy workloads |

**Distribution.** The same Python API serves a single node, a replica set or a sharded
cluster; only the connection string changes.

- **Replica sets:** record reads can be offloaded to a secondary while the version chain,
  which must stay fresh, is read from the primary (`read_mode='split'`), and writes take a
  configurable write concern.
- **Sharded clusters:** collections are sharded on a shard key you choose. A key on the field
  that evolves makes evolved copies move between shards; a key the operations never touch
  keeps them in place. Documents missing the shard key are still stored and evolved.

---

## Quick start

```bash
uv sync                                   # Python 3.12+ and uv
docker compose up --build -d              # a MongoDB 8.0 node on localhost:27017
uv run pytest semantic_heterogeneous_database/tests -v
```

```python
from datetime import datetime
from semantic_heterogeneous_database import BasicCollection

col = BasicCollection('mydb', 'cities', operation_mode='preprocess')
col.insert_one('{"city": "Piçarras", "population": 50000}', datetime(2000, 1, 1))
col.execute_operation('translation', datetime(2004, 1, 1),
                      {'fieldName': 'city', 'oldValue': 'Piçarras', 'newValue': 'Balneário Piçarras'})
col.pretty_print(col.find_many({'city': 'Balneário Piçarras'}))   # finds the 2000 record
```

---

## Guides

| Guide | What it covers |
|---|---|
| [Deployments](guides/deployments.md) | the four ways to provide MongoDB: local, single node, replica set (3 or 5 nodes), sharded cluster (1, 4, 7 or 8 shards) |
| [Using the library](guides/library.md) | the Python API, reading from a chosen node, sharded collections |
| [Benchmarks](guides/benchmarks.md) | `bench.sh` (B1–B4) and `shard-bench.sh` (S1–S5): experiments, options, profiles, corpora, result schemas |
| [Running on Google Cloud](guides/cloud.md) | `deploy/gcp/`: real multi-VM clusters, quotas, unattended campaigns |
| [Tests](guides/testing.md) | the unit, distributed and cluster test suites |
| [Operator CLI](guides/cli.md) | `mellow_cli`: an interactive shell over a running deployment |
| [DATASUS corpus](analysis/dataset-real-transition.md) | the real dataset: where to download it, where to put it, and what the benchmarks load |

---

## Data and results

**Synthetic data** is generated at runtime (`benchmarks/database_generator.py`), so a fresh
clone benchmarks with no setup.

**Real data** is the DATASUS mortality dataset with its CID-9 → CID-10 and municipality
operations:

> NEPOMUCENO, P. I. S.; BRAGHETTO, K. *Dataset for Evaluating Semantic Evolution Handling in
> MellowDB: Query Rewriting vs. Data Preprocessing*. Mendeley Data, V1, 2025.
> DOI: [10.17632/ytfdw568kk.1](https://doi.org/10.17632/ytfdw568kk.1).

The harness reads it from `dataset/MellowDB_experiments/`. The repository tracks the part the
benchmarks use (the 1988–2003 window and the operations file); the rest of the download
stays local. See [the dataset spec](analysis/dataset-real-transition.md#getting-the-data).

**Results.** `results-cloud/` holds the CSVs of the cloud campaigns, analysed in
`analysis/analysis_results.ipynb`:

| Directory | Experiments | Deployments | Corpus |
|---|---|---|---|
| `results-cloud/replication/` | B1–B4 | `single`, `rs3`, `rs5` | synthetic |
| `results-cloud/sharding-synthetic/` | S1–S5 | `sh1`, `sh4`, `sh7` | synthetic |
| `results-cloud/sharding-real/` | S1–S3 | `sh1`, `sh4`, `sh7` | DATASUS 1988–2003 |

Each is laid out as `<deployment>/<experiment>/<experiment>_<profile>_<date>.csv`, with 3
repetitions per cell. Local benchmark runs write to `results/`, which is git-ignored.

---

## Project structure

```
semantic_heterogeneous_database/     # the MellowDB library
  BasicCollection.py                 #   public API
  Collection.py                      #   core engine: insert, find, query rewriting, write concern
  TranslationOperation.py            #   1 → 1
  GroupingOperation.py               #   N → 1
  UngroupingOperation.py             #   1 → N
  SemanticOperation.py               #   abstract base class
  sharding.py                        #   shard key, mongos detection, idempotent sharding, placement
  exceptions.py
  tests/                             #   unit tests (any MongoDB topology)

benchmarks/
  harness/                           # the benchmark harness
    profiles.py                      #   smoke/small/medium/full sizing
    topology.py                      #   deployment → compose file + node URIs
    corpus.py                        #   synthetic and DATASUS corpora
    workload.py                      #   concurrent load driver (warmup + fixed window)
    metrics.py                       #   throughput and latency percentiles
    results.py                       #   the CSV schemas and the writer
    resume.py                        #   which cells of a campaign already ran
    runner.py                        #   B-series plumbing (read targets, write concern)
    shard_runner.py                  #   S-series plumbing (shard keys, chunk size)
    sharding_metrics.py              #   distribution, relocation, jumbo chunks, balancer
    cell_setup.py                    #   shard key matrix, pre-split, pre-flight guard
  experiments/                       # one module per experiment: b1–b4, s1–s5
  database_generator.py              # synthetic records and operations
  simulations.py                     # legacy single-node benchmark CLI
  bench_utils.py                     # write-concern helpers
  legacy/                            # older experiments, pending rework
  tests/                             # harness, experiment and cloud-script tests

bench.sh                             # replication benchmarks (Docker + bash only)
shard-bench.sh                       # sharding benchmarks (Docker + bash only)

deploy/gcp/                          # cloud layer: provision, init, run, campaign, teardown
docker/
  runner/                            #   Python 3.12 runner image
  replicaset/                        #   replica-set init scripts (local and cloud)
  sharded/                           #   config server + shard init and addShard
docker-compose.yml                   # single node
docker-compose.replicaset.yml        # 3-node replica set
docker-compose.replicaset5.yml       # 5-node replica set
docker-compose.shard{1,4,7,8}.yml    # sharded clusters

mellow_cli/                          # operator CLI and its tests
tests/distributed/                   # tests that require a replica set

dataset/MellowDB_experiments/        # DATASUS: the tracked 1988–2003 window + operations
results-cloud/                       # cloud campaign results (see above)
analysis/
  analysis_results.ipynb             #   analysis of results-cloud/
  dataset-real-transition.md         #   DATASUS corpus specification
  datasus/, random/                  #   R plotting scripts of the earlier single-node results

guides/                              # the guides linked above
pyproject.toml                       # dependencies and pytest configuration
```

The benchmark scripts run in place (the library is not pip-installed), so each one adds the
repository root to `sys.path` before importing `semantic_heterogeneous_database`.
