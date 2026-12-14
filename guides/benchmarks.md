# Benchmarks

Two entrypoints run the experiments in Docker on a single host: `./bench.sh` for
replication (B1–B4) and `./shard-bench.sh` for sharding (S1–S5). To run them on real
multi-VM clusters instead, see [cloud.md](cloud.md); that is how the results in
`results-cloud/` were produced.

## Replication benchmarks (`bench.sh`)

The distributed extension raises questions the original single-node benchmarks could not
ask — does offloading reads to secondaries actually buy throughput, and does replication
change which evolution strategy wins? `./bench.sh` answers them reproducibly.

**Your machine needs only Docker and bash.** MongoDB, the MellowDB library and every
experiment run inside containers; `bench.sh` just sequences them.

```bash
./bench.sh b1                       # profile=small, the experiment's default deployments
./bench.sh b1 --profile smoke       # ~1 minute sanity run
./bench.sh all --profile full       # the real result run
```

For each deployment in the sweep it runs: **compose up → wait for a healthy primary →
run the experiment in an in-network runner container → write the CSV → `compose down -v`**.

> **`bench.sh` is destructive by design.** Every cell ends with `docker compose down -v`,
> which deletes that deployment's volumes so the next cell starts from clean data. Do not
> point it at a deployment holding data you care about.

### The experiments

| ID | Question it answers | Default deployments |
|----|---------------------|---------------------|
| `b1` | Does routing record reads to secondaries raise aggregate query throughput? Workers are assigned nodes round-robin, so reads genuinely fan out. | `single,rs3,rs5` |
| `b2` | What does durability cost as the cluster grows? Insert-only, swept across write concerns `1 / majority / all`. | `single,rs3,rs5` |
| `b3` | Does distribution change which strategy wins? Mixed read/write across `preprocess` vs `rewrite`. | `single,rs3,rs5` |
| `b4` | How does query cost grow as semantic operations stack up (chain length 1→10, on a chained translation corpus)? | `single,rs3` |

`./bench.sh all` runs `b1`, `b2`, `b4`, then `b3` (largest matrix last).

> `bench.sh` refuses `sh1` / `sh4` / `sh8`, and the B-series experiments refuse them too:
> their central axes — `read_target`, `read_mode`, `write_concern` — mean nothing on
> single-node shards. Sharding has its own entrypoint,
> [`./shard-bench.sh`](#sharding-benchmarks-shard-benchsh).

### Options

| Option | Default | Meaning |
|--------|---------|---------|
| `--profile <smoke\|small\|medium\|full>` | `medium` | Sizing profile (below) |
| `--deployments <csv>` | per experiment | Override the sweep, e.g. `single,rs3` |
| `--corpus <synthetic\|real\|real_indexed\|real_transition>` | `synthetic` | Data source (below) |
| `--out <dir>` | `results` | Output directory — **must be repo-relative** (below) |
| `--keep-going` | off | Continue the sweep after a failing cell |
| `--fresh` | off | Re-run cells that already have rows |

> **`--out` is read inside the runner container**, where the repository is mounted at
> `/app`. An absolute host path would be written inside the container and lost when it
> exits, taking the campaign's resume state with it — so an absolute path is refused
> outright rather than silently discarding results.

**Campaigns are resumable.** Every row is written the moment it is measured, and a cell
that already has rows is skipped, so an interrupted run keeps everything it finished and
re-running continues where it stopped. The scan covers every CSV in the experiment's
directory, not just today's, so a campaign split across days resumes correctly. `--fresh`
runs everything again.

### Profiles

Sizes are fixed data, never derived from the machine, so numbers stay comparable across
machines. The default is deliberately small enough to finish on a modest laptop.

| Profile | Records | Clients | Warmup | Window | Reps | Real-corpus files | Rough runtime |
|---------|---------|---------|--------|--------|------|-------------------|---------------|
| `smoke` | 1 000 | 2 | 2 s | 5 s | 1 | 1 | ~1 min |
| `small` | 20 000 | 4 | 5 s | 20 s | 3 | 3 | ~10 min |
| `medium` (default) | 100 000 | 6 | 10 s | 40 s | 3 | 10 | hours |
| `full` | 200 000 | 8 | 10 s | 60 s | 5 | all | many hours |

`records` sizes the synthetic corpus. `real` and `real_indexed` are sized instead by how
many of the 43 yearly DATASUS CSVs to load, since their record count is fixed by the data.
`real_transition` always loads its 16-file window, whatever the profile.

### Synthetic vs real data

The default corpus is **synthetic**: `DatabaseGenerator` fabricates records and semantic
operations at runtime, so a fresh clone benchmarks with zero setup.

The real corpora use the DATASUS mortality dataset at `dataset/MellowDB_experiments/`
(yearly source CSVs plus the CID-9 → CID-10 and municipality operations: 170 operations,
written as 220 rows because a grouping or ungrouping takes one row per value):

| Corpus | What it loads |
|---|---|
| `real` | the first yearly files, as many as the profile's real-corpus file count |
| `real_indexed` | the same, with indexes on the query fields |
| `real_transition` | the 1988–2003 window around the CID-9 → CID-10 switch, indexed; S1 defers the `cid` operations and measures applying them |

The repository tracks only what `real_transition` reads (the 16 files of 1988–2003 and the
operations file). The other corpora need the full download; see
[the dataset spec](../analysis/dataset-real-transition.md#getting-the-data). If the dataset
is missing, the run **fails immediately naming the expected path** rather than silently
falling back to synthetic and mislabelling the results.

> Real-corpus runs are far slower: every cell rebuilds the corpus, and on the 1988–2003
> window that means loading ~2 M records.

### Results

Every experiment appends rows to `results/<experiment>/<experiment>_<profile>_<date>.csv`
(`results/` is git-ignored; the curated cloud results live in `results-cloud/`). **The four B-series experiments share one wide schema**, so their CSVs
concatenate and filter cleanly in pandas. The S series has
[a schema of its own](#reading-the-results); do not concatenate the two.

```python
import pandas as pd, glob
df = pd.concat([pd.read_csv(f) for f in glob.glob("results/*/*.csv")], ignore_index=True)
```

Columns worth knowing:

| Column | Meaning |
|--------|---------|
| `read_target` | `primary`, `secondaries` (split mode), or `secondaries_single_source` |
| `read_mode` | `split` = version chain from primary, records from the read node; `single_source` = both from the read node |
| `mix` | `read_only`, `write_only`, `read_heavy` (95 % reads), `write_heavy` (5 % reads) |
| `chain_length` | Number of stacked semantic operations in the corpus |
| `setup_insert_s` / `setup_operations_s` | Corpus build cost — where `preprocess` pays and `rewrite` does not |
| `error_rate` | Failed attempts / all attempts. Any cell above 1 % also prints a warning; treat those rows with suspicion |
| `git_sha`, `mongo_version`, `host_cpus`, `host_mem_gb` | Provenance, so results from different machines are never silently compared |

Columns that do not apply to an experiment are left empty. The analysis of the cloud
results is in `analysis/analysis_results.ipynb`.

---

## Sharding benchmarks (`shard-bench.sh`)

Sharding gets an entrypoint of its own. It shares the neutral machinery with `bench.sh` —
profiles, metrics, the load driver, the corpus builders — and nothing else: the B series is
built around `read_target`, `read_mode` and `write_concern`, and all three are meaningless
on single-node shards.

```bash
./shard-bench.sh s1                       # profile=medium, deployments sh1,sh4,sh7
./shard-bench.sh s3 --profile smoke        # a few minutes, proves the pipeline
./shard-bench.sh all --profile medium      # s1, s3, s4, s5
```

### The experiments

| ID | Question it answers | Kind |
|----|---------------------|------|
| `s1` | What does applying one semantic operation cost, and how much data does it move between shards? | one-shot event |
| `s2` | Once the evolution has unbalanced the cluster, what does it cost to put it back? | one-shot event, balancer on |
| `s3` | What is naming the shard key in a filter worth, and what does it cost not to? | steady state |
| `s4` | Does the rewrite's advantage over preprocess grow with the shard count? | steady state, mixed load |
| `s5` | What does MellowDB's schemaless promise cost on a cluster? | one-shot event |

`s2` has no sweep of its own: it rides along on `s1`'s core cells, because building a corpus
is 99% of a cell's cost and `s2` measures a second thing about the state `s1` just created.
`./shard-bench.sh all` therefore runs `s1 s3 s4 s5`, and `s2`'s rows appear anyway;
`./shard-bench.sh s2` alone only points you at `s1`.

### The shard key matrix

S1 and S3 sweep six shard keys. The axis that matters is **how the key relates to semantic
evolution**, not whether it is hashed or ranged:

| | hashed | ranged |
|---|--------|--------|
| **`_id`** — a system field | control: copies scatter at random, nothing unbalances | declared negative control: ObjectId only grows, so everything lands in the last chunk |
| **a data field** the operations never touch | the realistic production choice | the realistic choice, plus whatever skew the data has |
| **the field that evolves** | the copies move | the copies move, and skew concentrates them |

`_id` is the control the other two rows are read against: `split_processed_records` unsets
`_id` before the `$merge`, so every copy is born with a fresh one and lands wherever it
hashes.

### Options beyond `bench.sh`'s

| Option | Default | Meaning |
|--------|---------|---------|
| `--chunk-size-mb <n>` | `1` | Cluster-wide chunk size |
| `--first-rep <n>` | `0` | Number repetitions from `n`, to add repetitions to an earlier run: cells resume by repetition, so new numbers run instead of being skipped |

**1 MB is an experimental condition, not a production default.** MongoDB's built-in 128 MB
makes the balancer inert at any corpus size this campaign can afford — a measured run of
four chunks holding 956 KB produced zero migrations — so `s2` would report a cluster that
never needed rebalancing. Say so in anything published from these numbers.

### Reading the results

The S series writes **its own CSV schema**, disjoint from the B series': one wide schema
covering both would leave every row of each half empty.

| Column | Meaning |
|--------|---------|
| `shards` | 1, 4, 7 or 8 |
| `shard_key_role` / `shard_key_kind` | `id` / `data` / `evolved`, and `hashed` / `ranged` |
| `skew` | Zipf exponent of the synthetic corpus. Also the coverage axis: at a 20-value domain the most frequent value covers 6% at skew 0, 46% at 1.5 and 83% at 3.0 — the range DATASUS's `cid` sits in |
| `dist_before` / `dist_after` | Documents per shard as JSON, every shard listed. The raw datum the rest derives from |
| `imbalance_before` / `imbalance_after` | Heaviest shard over a fair share. 1.0 is perfect, and the shard count is the worst possible |
| `docs_relocated` | Copies that landed on a shard other than the one their original sits on |
| `jumbo_chunks` | Chunks too large for MongoDB to move |
| `chunks_moved` / `bytes_moved` / `converge_s` | What rebalancing cost (`s2`) |
| `shards_touched` | How many shards a query reached, from the query planner (`s3`) |

Two things that will trip up the analysis:

- **There is no `coverage` column.** A uniform corpus cannot honour a requested coverage —
  every value covers about 1/cardinality of it — so asking for 80% of a 20-value domain
  touches 6%. What an operation really touched is `docs_written / docs_before`.
- **`skew` collides with `DataFrame.skew()`.** `f.skew == 3.0` compares a method and
  silently matches nothing. Use `f['skew']`.

### What the numbers cannot say yet

- **`smoke` cannot measure `s2`.** A 1000-record corpus is around 350 KB, below the 1 MB
  chunk size, so there is nothing to rebalance and every cell reports zero migrations. It
  proves the pipeline, not the measurement.
- **`docs_relocated` is a coin flip per cell, not a rate.** A translation sends every copy
  to the one shard its new value routes to, so a single repetition says only whether that
  shard happened to be the origin. Each repetition draws a different corpus; read the
  repetitions together.

---

## Legacy single-node CLI (`simulations.py`)

The older benchmark CLI drives one MongoDB directly (any of the
[deployments](deployments.md)) and writes one CSV per run:

```bash
uv run benchmarks/simulations.py \
    --records=200000 --versions=5 --fields=20 --domain=40 \
    --repetitions=3 --evolution_fields=2 --operations=500 \
    --update_percent=0.05 --mode=preprocess --method=operations_first \
    --destination=results/local_preprocess.csv
```


| Argument | Type | Description |
|----------|------|-------------|
| `--records` | int | Number of records to generate |
| `--versions` | int | Number of semantic evolution operations to apply |
| `--fields` | int | Number of attributes per record |
| `--domain` | int | Number of distinct values per attribute |
| `--evolution_fields` | int | Number of attributes that will undergo semantic evolution |
| `--operations` | int | Number of benchmark operations (inserts + queries) |
| `--update_percent` | float [0–1] | Fraction of operations that are inserts (0 = read-only, 1 = write-only) |
| `--method` | string | Initialization strategy: `operations_first` or `insertion_first` |
| `--mode` | string | Semantic evolution strategy: `preprocess` or `rewrite` |
| `--repetitions` | int | Number of times to repeat the test |
| `--destination` | string | Output CSV file path (use `results/…` to keep it git-ignored) |
| `--host` | string | MongoDB host (overrides `MONGO_HOST`; default `localhost`) |
| `--mongo_uri` | string | Full MongoDB URI — use for replica sets |
| `--write_concern` | string | Write concern: `1`, `majority` (default), or `all` |
| `--nodes` | int | Replica-set member count — written to the CSV as metadata |
| `--read_uri` | string | Direct URI of the node to read records from (e.g. a secondary). Default: read from the primary |
| `--read_mode` | string | `split` (default): version chain from primary, records from `--read_uri`; `single_source`: everything from `--read_uri` |

### Initialization strategies

| Method | Description |
|--------|-------------|
| `operations_first` | Register all semantic evolutions first, then insert records. Faster overall. |
| `insertion_first` | Insert records first, then register evolutions (triggers full reprocessing). Benefits from indexes. |

For the full list:

```bash
uv run benchmarks/simulations.py --help
```
