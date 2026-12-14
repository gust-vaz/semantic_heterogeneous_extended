# Using MellowDB as a library

The same API serves a single node, a replica set or a sharded cluster: only the
connection string changes, plus an optional shard key when sharding. To get a MongoDB to
connect to, see [deployments.md](deployments.md).

```python
from semantic_heterogeneous_database import BasicCollection
from datetime import datetime

# Single node (default)
col = BasicCollection('mydb', 'mycollection', operation_mode='preprocess')

# Replica set
col = BasicCollection(
    'mydb', 'mycollection',
    mongo_uri='mongodb://localhost:27017/?directConnection=true',
    operation_mode='preprocess',
    write_concern='majority',
)

# Insert records with their validity date
col.insert_one('{"city": "Piçarras", "population": 50000}', datetime(2000, 1, 1))

# Register a semantic evolution: "Piçarras" was renamed in 2004
col.execute_operation('translation', datetime(2004, 1, 1), {
    'fieldName': 'city',
    'oldValue': 'Piçarras',
    'newValue': 'Balneário Piçarras',
})

# Load many evolution operations from a CSV file
col.execute_many_operations_by_csv('operations.csv', 'type', 'valid_from')

# Query transparently — returns records from all periods under the current name
results = col.find_many({'city': 'Balneário Piçarras'})
col.pretty_print(results)

# Create indexes for better query performance
col.create_index(['city'])
```

## Reading from a specific node (replica sets)

On a replica set you can offload the heavy *record* reads to a chosen node while the
*version chain* (which must stay fresh for correct translation) keeps reading from the
primary. Writes always go to the primary — MongoDB enforces this.

```python
# read_mode='split' (default):
#   writes        -> primary    (localhost:27017)
#   version chain -> primary    (localhost:27017)
#   record data   -> secondary  (localhost:27018)
col = BasicCollection(
    'mydb', 'mycollection',
    mongo_uri='mongodb://localhost:27017/?directConnection=true',   # primary   -> writes + version chain
    read_uri='mongodb://localhost:27018/?directConnection=true',    # secondary -> record data
    read_mode='split',
)

# read_mode='single_source' (read everything from one node; accepts staleness on purpose):
#   writes        -> primary    (localhost:27017)
#   version chain -> secondary  (localhost:27019)
#   record data   -> secondary  (localhost:27019)
col = BasicCollection(
    'mydb', 'mycollection',
    mongo_uri='mongodb://localhost:27017/?directConnection=true',   # primary   -> writes
    read_uri='mongodb://localhost:27019/?directConnection=true',    # secondary -> version chain + record data
    read_mode='single_source',
)

# Switch the read node / mode at runtime (e.g. point reads at a different secondary)
col.set_read_source('mongodb://localhost:27019/?directConnection=true', read_mode='split')
col.set_read_source(None)   # back to reading everything from the primary
```

## Sharded clusters

Connect through the router and pass a `shard_key` — MongoDB's own key pattern, the same
dictionary `shardCollection` takes:

```python
col = BasicCollection(
    'mydb', 'mycollection',
    mongo_uri='mongodb://localhost:27017',   # the mongos router
    operation_mode='preprocess',
    shard_key={'city': 'hashed'},            # or {'city': 1}, {'_id': 'hashed'}
)
```

- **What gets sharded:** in `preprocess` mode, the raw collection and
  `<collection>_processed`; in `rewrite` mode, the raw collection. The version chain and the
  columns metadata are never sharded — they are small and stay whole on the database's
  primary shard.
- **Idempotent:** reopening a collection with the same key does nothing, and a different key
  raises `MellowDBError` instead of re-sharding. With no `shard_key`, an existing shard key is
  discovered and used.
- **Off a cluster:** against a single node or a replica set the key is ignored with a
  `RuntimeWarning`, so the same code runs everywhere.
- **Schemaless:** a document may lack the shard key field. It is stored, and `preprocess`
  still evolves it; its evolved copies are written back by the driver instead of `$merge`,
  so more slowly.
- **Ranged keys and small data:** a ranged key starts as a single chunk, so a small
  collection stays on one shard; a hashed key spreads from the start.

To see where the data actually is:

```python
from semantic_heterogeneous_database import sharding

sharding.distribution(col.collection.db, 'mycollection_processed')
# e.g. {'shard1': 122, 'shard2': 133, 'shard3': 138, 'shard4': 74}
```
