import os
import shutil
import tempfile
from datetime import datetime
from semantic_heterogeneous_database import BasicCollection, sharding


READ_NODE_ON_CLUSTER = ("a sharded cluster has no secondaries to read from: "
                        "read-node applies to replica sets only")


def parse_years(text):
    """'1988-2003' -> (1988, 2003); a single '1996' -> (1996, 1996)."""
    first, _, last = text.partition("-")
    first, last = int(first), int(last or first)
    if first > last:
        raise ValueError(f"years run backwards: {text}")
    return first, last


def files_in_years(folder, years):
    """The CSVs in `folder` whose year - the name's last _-separated part, as in
    mortalidade_9_processed_1988.csv - falls in `years`, inclusive."""
    first, last = years
    names = []
    for name in sorted(os.listdir(folder)):
        stem, extension = os.path.splitext(name)
        year = stem.rsplit("_", 1)[-1]
        if extension == ".csv" and year.isdigit() and first <= int(year) <= last:
            names.append(name)
    return names


class MellowSession:
    """Shared engine: wraps one BasicCollection and exposes operator actions."""

    def __init__(self, mongo_uri, db, collection="records",
                 operation_mode="preprocess", write_concern="majority",
                 read_uri=None, read_mode="split", shard_key=None):
        self.mongo_uri = mongo_uri
        self.db = db
        self.collection_name = collection
        self.operation_mode = operation_mode
        self.write_concern = write_concern
        self.read_mode = read_mode
        self.read_node = self._node_label(read_uri)
        self._collection = BasicCollection(
            db, collection, mongo_uri, operation_mode,
            write_concern=write_concern, read_uri=read_uri, read_mode=read_mode,
            shard_key=shard_key,
        )
        if read_uri is not None and self._on_cluster():
            raise ValueError(READ_NODE_ON_CLUSTER)
        # What the raw collection is really sharded on: the key passed, or the one an
        # earlier run set (the library discovers it). None off a cluster.
        self.shard_key = getattr(self._collection.collection, "_shard_key", None)

    def insert(self, json_string, valid_from):
        self._collection.insert_one(json_string, valid_from)

    def load_csv(self, folder, date_field="RefDate", delimiter=",", date_format="%Y-%m-%d",
                 years=None, index=()):
        """Load every CSV in `folder`, or only those of `years` (first, last), then
        build one index per field in `index`. Returns how many files were loaded.

        The library loads a whole folder, so a year window is copied to a scratch
        folder first - the same way the benchmarks load their DATASUS window."""
        staging = None
        source = folder
        if years is not None:
            names = files_in_years(folder, years)
            if not names:
                raise ValueError(f"no CSV in {folder} has a year in {years[0]}-{years[1]}")
            staging = tempfile.mkdtemp(prefix="mellow_load_")
            for name in names:
                shutil.copy2(os.path.join(folder, name), staging)
            source = staging
        else:
            names = [name for name in os.listdir(folder) if name.endswith(".csv")]
        try:
            self._collection.insert_many_by_csv(source, date_field, date_format, delimiter)
        finally:
            if staging:
                shutil.rmtree(staging, ignore_errors=True)
        for field in index:
            self._collection.create_index([field])
        return len(names)

    def apply_operations_csv(self, file):
        self._collection.execute_many_operations_by_csv(file, "type", "valid_from")

    def apply_operation(self, op_type, valid_from, args):
        self._collection.execute_operation(op_type, valid_from, args)

    def query(self, query):
        return list(self._collection.find_many(query))

    def count(self, query):
        return self._collection.count_documents(query)

    def drop(self):
        self._collection.collection.client.drop_database(self.db)

    def _on_cluster(self):
        return sharding.is_mongos(self._collection.collection.client)

    def set_read_node(self, node, mode="split"):
        if self._on_cluster():
            raise ValueError(READ_NODE_ON_CLUSTER)
        if node == "primary":
            self._collection.set_read_source(None, mode)
            self.read_node = "primary"
        else:
            read_uri = f"mongodb://localhost:{node}/?directConnection=true"
            self._collection.set_read_source(read_uri, mode)
            self.read_node = str(node)
        self.read_mode = mode

    @staticmethod
    def _node_label(read_uri):
        """Display label for a read source: 'primary', or the bare port of a direct URI."""
        if read_uri is None:
            return "primary"
        host_port = read_uri.split("//", 1)[-1].split("/", 1)[0]
        return host_port.rsplit(":", 1)[-1] if ":" in host_port else read_uri

    def status(self):
        return {
            "db": self.db,
            "collection": self.collection_name,
            "operation_mode": self.operation_mode,
            "write_concern": self.write_concern,
            "read_node": self.read_node,
            "read_mode": self.read_mode,
            "shard_key": self.shard_key,
        }
