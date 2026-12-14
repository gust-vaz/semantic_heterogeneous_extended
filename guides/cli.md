# Operator CLI (`mellow_cli`)

An interactive shell + one-shot subcommands to operate a real database. Run from the repo root:

```bash
# Start a 3-node replica set and drop into the shell
uv run python -m mellow_cli up --deployment rs3 --db mortality --mode preprocess

# In the shell — load the DATASUS window the benchmarks use (the part the repository
# tracks), index it like they do, apply the CID-9→CID-10 evolutions, query
mellow> load dataset/MellowDB_experiments/source_data RefDate --years 1988-2003 --index cid,municipio,UF
mellow> operations dataset/MellowDB_experiments/semantic_operations/operations_cid9_cid10.csv
mellow> query {'cid': '104 Acidentes de transporte'}
mellow> read-node 27018          # offload record reads to a secondary (split mode)
mellow> status
mellow> exit                     # data + containers preserved
```

One-shot equivalents (each connects, runs, exits):

```bash
uv run python -m mellow_cli connect --deployment rs3 --db mortality   # reattach to the shell
uv run python -m mellow_cli query --deployment rs3 --db mortality "{'cid': '104 Acidentes de transporte'}"
uv run python -m mellow_cli destroy --deployment rs3 --db mortality --yes   # drop DB + docker compose down -v
```

| Command | Effect |
|---------|--------|
| `up --deployment single\|rs3\|rs5\|sh1\|sh4\|sh7\|sh8` | compose up + wait + connect (on the sharded stacks, waits until every shard is registered) |
| `connect` / `shell` | attach to a running deployment (no Docker touch) |
| `load <folder> [date_field] [--years A-B] [--index f1,f2]` | bulk-load a folder of CSVs, optionally only the files of years A–B (the year is the file name's last `_` part), then index each listed field. One-shot: `load <folder> --date-field RefDate --years 1988-2003 --index cid,municipio,UF` |
| `operations <file>` | apply a `;`-delimited operations CSV |
| `query '<dict>'` / `count '<dict>'` | query (dict or single-quoted dict syntax) |
| `read-node <port\|primary> [split\|single_source]` | switch the record-read node live (replica sets only; refused on a sharded cluster) |
| `drop --yes` | drop the database, keep Docker running |
| `destroy --yes` | drop the database **and** `docker compose down -v` |

On `sh1` / `sh4` / `sh7` / `sh8` the CLI connects to the router on port `27017` (it does not
read `MONGOS_HOST_PORT`). Pass `--shard-key` to shard the collections it creates, in either
dict syntax:

```bash
uv run python -m mellow_cli up --deployment sh7 --db mortality --shard-key "{'cid': 'hashed'}"
```

Without it, new collections are not sharded and live whole on the database's primary shard.
A collection already sharded (by an earlier run or through the library) is discovered and used
as is; `status` shows the key in use. Shards have no secondaries, so `read-node` and
`--read-node` are refused on a sharded cluster.
