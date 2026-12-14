# Deployments: four ways to run MellowDB

All four run the same library; they differ only in how MongoDB is provided. For real
multi-VM clusters, see [cloud.md](cloud.md).

| # | Way to run | MongoDB provided by | Best for |
|---|------------|---------------------|----------|
| **1** | [Local](#1-local) | a MongoDB you install and run yourself | library development, quick local runs |
| **2** | [Single node via Docker Compose](#2-single-node-via-docker-compose) | one Docker container | reproducible single-node runs |
| **3** | [Replica set via Docker Compose](#3-replica-set-via-docker-compose-3-or-5-nodes) | 3 or 5 Docker containers | replication, failover, consistency |
| **4** | [Sharded cluster via Docker Compose](#4-sharded-cluster-via-docker-compose-1-4-7-or-8-shards) | a config server, 1, 4, 7 or 8 shards and a router | partitioning, shard keys |

Every stack publishes on host port `27017` by default, so run one at a time.

---

## 1. Local

Run MellowDB directly against a MongoDB you manage yourself.

```bash
# 1. Python 3.12+
python3 --version

# 2. uv (Python package manager)
curl -Ls https://astral.sh/uv/install.sh | sh

# 3. Project dependencies
uv sync

# 4. MongoDB 8.0 (Ubuntu example)
curl -fsSL https://www.mongodb.org/static/pgp/server-8.0.asc | \
    sudo gpg -o /usr/share/keyrings/mongodb-server-8.0.gpg --dearmor
echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg ] \
https://repo.mongodb.org/apt/ubuntu $(lsb_release -cs)/mongodb-org/8.0 multiverse" | \
    sudo tee /etc/apt/sources.list.d/mongodb-org-8.0.list
sudo apt-get update && sudo apt-get install -y mongodb-org
sudo systemctl start mongod
```

The library connects to `localhost:27017` by default; scripts accept `--host` or the
`MONGO_HOST` environment variable. Stop MongoDB with `sudo systemctl stop mongod`.

---

## 2. Single node via Docker Compose

A MongoDB container plus a Python "runner" container; nothing to install but Docker.

```bash
docker compose up --build -d
docker compose ps          # wait until mongodb is "healthy"
```

This starts MongoDB 8.0 with a persistent volume (`mongodb_data`) and a health check.
Inside the runner, `MONGO_HOST` is preset to `mongodb` (the Compose service name), and the
repository is mounted at `/app`, so anything written under `results/` lands in your
checkout.

```bash
docker compose run --rm runner python -m pytest -v    # run the tests in the container
docker compose down        # stop, keep the data volume
docker compose down -v     # stop and delete all data
```

---

## 3. Replica set via Docker Compose (3 or 5 nodes)

| Topology | Compose file | Members (host ports) |
|----------|--------------|----------------------|
| 3 nodes | `docker-compose.replicaset.yml` | primary `27017`, secondaries `27018`, `27019` |
| 5 nodes | `docker-compose.replicaset5.yml` | primary `27017`, secondaries `27018`–`27021` |

```bash
docker compose -f docker-compose.replicaset.yml up -d      # or docker-compose.replicaset5.yml
```

A one-shot `mongo-init` container runs `rs.initiate(...)` and exits once a primary is
elected. Wait ~30 seconds, then verify:

```bash
mongosh --port 27017 --eval "rs.status().members.map(m => ({name: m.name, state: m.stateStr}))"
```

Expected: one `PRIMARY`, the rest `SECONDARY`. Connect with
`mongodb://localhost:27017/?directConnection=true`.

```bash
docker compose -f docker-compose.replicaset.yml down       # keep data volumes
docker compose -f docker-compose.replicaset.yml down -v    # delete all data
```

---

## 4. Sharded cluster via Docker Compose (1, 4, 7 or 8 shards)

One config server, one to eight shards and one `mongos` router. MellowDB talks only to the
router, so it is the only service that publishes a host port.

| Topology | Compose file | Services |
|----------|--------------|----------|
| 1 shard | `docker-compose.shard1.yml` | `cfg1`, `shard1`, `mongos` |
| 4 shards | `docker-compose.shard4.yml` | `cfg1`, `shard1`–`shard4`, `mongos` |
| 7 shards | `docker-compose.shard7.yml` | `cfg1`, `shard1`–`shard7`, `mongos` |
| 8 shards | `docker-compose.shard8.yml` | `cfg1`, `shard1`–`shard8`, `mongos` |

**`sh1` exists to be measured against.** It is the same code path as the others (a
router, a config server, sharded collections) with nothing to distribute, so it is the
intercept the scale axis is read from. Comparing `sh4` against a plain standalone would
change the router, the config server and the shard count all at once.

Each shard is a single-node replica set: this deployment answers questions about
partitioning, not replication. There is no secondary to offload reads to, so `read_uri` /
`read_mode` do not apply.

```bash
docker compose -f docker-compose.shard4.yml up -d
docker compose -f docker-compose.shard4.yml wait mongo-init   # exits 0 once the cluster is ready
```

The one-shot `mongo-init` container initiates the config server and every shard, then
registers the shards with the router. It is safe to re-run. Verify:

```bash
docker compose -f docker-compose.shard4.yml logs --no-log-prefix mongo-init | tail -1
docker compose -f docker-compose.shard4.yml exec -T mongos \
    mongosh --quiet --eval 'db.getSiblingDB("config").shards.countDocuments({})'
```

Expected: `Sharded cluster ready with 4 shards.` and `4`.

| Variable | Default | Effect |
|----------|---------|--------|
| `MONGOS_HOST_PORT` | `27017` | host port the router is published on |
| `MONGO_CACHE_GB` | `0.25` | WiredTiger cache per `mongod`; the minimum, so 8 shards fit a laptop |

If you adapt these files for another machine, keep the `nofile` ulimit: without it a shard
runs out of file descriptors under load and aborts.

```bash
docker compose -f docker-compose.shard4.yml down       # keep data volumes
docker compose -f docker-compose.shard4.yml down -v    # delete all data
```
