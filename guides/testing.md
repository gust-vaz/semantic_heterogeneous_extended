# Running the tests

MellowDB has two test suites:

- **Unit tests** (`semantic_heterogeneous_database/tests/`) need only a running MongoDB —
  single node, replica set or sharded cluster. Topology is detected automatically.
- **Distributed tests** (`tests/distributed/`) additionally require a running replica set.

A bare `uv run pytest` collects three directories — the library, the CLI and the benchmark
harness — including `slow` tests that bring Docker stacks up. Pass a path, or `-m "not slow"`,
to run less.

```bash
# Library unit tests
uv run pytest semantic_heterogeneous_database/tests -v

# Library, CLI and harness, without the slow Docker-driven tests
uv run pytest -m "not slow" -v

# Distributed tests — start a replica set first ([deployments.md](deployments.md#3-replica-set-via-docker-compose-3-or-5-nodes))
uv run pytest tests/distributed/ -m "not slow" -v          # fast: correctness + concurrency
uv run pytest tests/distributed/ -m slow -v --timeout=180  # slow: failover + consistency rate

# Everything (unit + fast distributed)
uv run pytest semantic_heterogeneous_database/tests/ tests/distributed/ -m "not slow" -v
```

## Running the tests without host Python

The same suites run inside the runner container, so a machine with only Docker can execute
them. Start a replica set first ([deployments.md](deployments.md#3-replica-set-via-docker-compose-3-or-5-nodes)), then:

```bash
docker compose -f docker-compose.replicaset.yml run --rm \
  --user "$(id -u):$(id -g)" -e HOME=/tmp \
  -e MONGO_HOST="mongodb://mongo-primary:27017/?directConnection=true" \
  runner python -m pytest benchmarks/tests -m "not slow" -q
```

`--user` keeps any files the run creates owned by you rather than root. `MONGO_HOST` points
at the Compose service hostname, which resolves inside the network but not from the host.

## What the distributed suite covers

| File | Marks | What it tests |
|------|-------|---------------|
| `test_distributed_correctness.py` | (none) | Semantic correctness of translation, grouping, rewrite mode on a replica set; verifies version reads route to PRIMARY with majority concern |
| `test_concurrent_operations.py` | (none) | Concurrent `execute_operation` calls leave the version chain consistent — no duplicate version numbers, no broken pointers |
| `test_failover.py` | `slow` | Primary failure and election: data written before failover survives; new operations work after election |
| `test_semantic_consistency_rate.py` | `slow` | Quantifies semantic correctness (F1) under combinations of write concern and version read concern; majority reads must yield 100 % F1 |
| `test_read_node_routing.py` | (none) | `read_mode='split'` reads records from the chosen node and the version chain from the primary; `single_source` reads both from the chosen node |

## Running the tests against a sharded cluster

Start a sharded cluster first ([deployments.md](deployments.md#4-sharded-cluster-via-docker-compose-1-4-7-or-8-shards)). Two environment variables decide what runs:

| Variable | Effect |
|----------|--------|
| `MELLOW_SHARD_KEY` | JSON shard key applied to every collection the suite builds, so the whole semantic suite runs sharded |
| `MELLOW_SHARDED=1` | Enables the tests that only make sense on a cluster (placement, shard key lifecycle); they are skipped otherwise |

```bash
# The whole library suite, with every collection sharded on _id
MONGO_HOST=mongodb://localhost:27017 MELLOW_SHARD_KEY='{"_id": "hashed"}' \
    uv run pytest semantic_heterogeneous_database/tests -v

# The cluster-only tests: the library's, and the sharding harness's
MELLOW_SHARDED=1 MONGO_HOST=mongodb://localhost:27017 \
    uv run pytest semantic_heterogeneous_database/tests/test_sharding.py \
                  semantic_heterogeneous_database/tests/test_split_materialization.py \
                  semantic_heterogeneous_database/tests/test_sharded_placement.py \
                  benchmarks/tests/test_sharding_metrics.py \
                  benchmarks/tests/test_cell_setup.py \
                  benchmarks/tests/test_experiment_s5.py -v
```

The Compose stacks themselves are tested by bringing each one up under its own project name
and port, so a cluster you already have running is never touched:

```bash
uv run pytest benchmarks/tests/test_sharded_init.py -m slow -v
```
