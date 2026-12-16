#!/usr/bin/env python
# -*- coding: utf-8 -*-

from __future__ import annotations
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
import logging
import os
import random
import time
from typing import Self, override
from typing_extensions import Awaitable, Optional, Callable, Dict, List, Tuple, Iterable, Any

from dolt_annex.datatypes.collection import RemoteStorageProtocol
from dolt_annex.file_keys.base import FileKey
from dolt_annex.filestore.base import FileStore
from dolt_annex.replicated_db.interface import TableFilter
from dolt_annex.datatypes import TableRow
from dolt_annex.config.base import Config
from dolt_annex.datatypes.repo import Repo
from dolt_annex.datatypes.table import DatasetSchema, FileTableSchema
import dolt_annex.replicated_db.interface as interface

from dolt_annex.dolt_connection import DoltSqlServer


logger = logging.getLogger(__name__)

# We must prevent data loss in the event the process is interrupted:
# - Original file names contain data that is lost when the file is added to the annex
# - Adding a file to the annex without updating the database can result in the file being effectively lost
# - The context manager ensures that the database cache will be flushed if the process is terminated, but this is not sufficient
#   in the event of SIGKILL, power loss, or other catastrophic failure, or if the flush fails.
# - But if we commit the database entries before adding the annex files, if the files don't get moved and we might not re-add them.
# - But we can just check what files remain in the import directoy.
# - So we have a separate branch
# The safe approach is the following:
# - Add the database entries
# - Move the annex files in a batch.

@dataclass
class DatabaseConnection(interface.ReplicatedDatabase):
    """
    A connection to a database that contains datasets.
    """
    dolt: DoltSqlServer
    # If True, dataset replicas never pull from or push to Dolt remotes.
    local_only: bool = False

    @dataclass(frozen=True)
    class TableLookupKey:
        uuid: FileStore.Id
        dataset: str
        table_name: str
        
    tables: Dict[TableLookupKey, TableReplica] = field(default_factory=dict)

    @classmethod
    @asynccontextmanager
    async def open(cls, base_config: Config, database_password: Optional[str] = None) -> AsyncGenerator[Self]:
        """Context manager for creating a Dataset object by connecting to the Dolt server."""
        # If configuration sets a port, use that.
        # Otherwise, use default port for connecting to an existing server and random port if we're spawning a new server.
        dolt_config = base_config.dolt
        connection = dolt_config.connection
        db_config = {
            "user": dolt_config.connection.user,
            "database": dolt_config.connection.database,
            "autocommit": dolt_config.connection.autocommit,
            **dolt_config.connection.extra_params,
        }
        if database_password is not None:
            db_config["password"] = database_password
        if os.name != 'nt' and connection.server_socket:
            db_config["unix_socket"] = connection.server_socket.as_posix()
        elif connection.hostname:
            db_config["host"] = connection.hostname
            port = random.randint(20000, 30000) if dolt_config.spawn_dolt_server else (connection.port or 3306)
            db_config["port"] = port
        else:
            raise ValueError("Either server_socket or hostname must be set in the Dolt connection configuration.")

        with (
            DoltSqlServer(dolt_config, connection.database, db_config) as dolt_server,
        ):
            conn = None
            try:
                conn = cls(dolt_server, local_only=base_config.local_only)
                yield conn
            finally:
                if conn is not None:
                    await conn.flush()

    async def flush(self):
        for table in self.tables.values():
            await table.flush()

    @contextmanager
    def open_dataset(self, dataset_schema: DatasetSchema):
        dataset = Dataset(self, dataset_schema)
        yield dataset

def diff_query(file_key_table: FileTableSchema, filters: List[TableFilter]) -> str:
    """
    Generates a SQL query to identify the files that exist on one remote but not another.
    Note that generating a SQL query this way is not safe from SQL injection, but SQL injection
    isn't part of the threat model, since any query that the application can run,
    the user can already run themselves.
    """
    return f"""
        SELECT
            `diff_type`,
            `{"to_" + file_key_table.file_column}`,
            {",".join("to_" + col for col in file_key_table.all_columns())},
            {",".join("from_" + col for col in file_key_table.all_columns())}
        FROM dolt_commit_diff_{file_key_table.name}
        WHERE from_commit = HASHOF(%s) AND to_commit = HASHOF(%s)
        {''.join(f" AND to_{f.column_name} = %s" for f in filters)}
        """

class Dataset(interface.ReplicatedDataset):
    """
    A dataset that contains one or more file tables.
    """
    conn: DatabaseConnection
    name: str
    schema: DatasetSchema

    @property
    def dolt(self) -> DoltSqlServer:
        return self.conn.dolt

    def __init__(self, conn: DatabaseConnection, schema: DatasetSchema):
        self.conn = conn
        self.name = schema.name
        self.schema = schema

    def initialize_dataset_source(self, repo: FileStore.Id):
        """
        Ensures that the Dolt repo contains the necessary branches for this dataset.
        """
        self.conn.dolt.maybe_create_branch(f"{repo}-{self.schema.name}", self.schema.empty_table_ref)

    @asynccontextmanager
    async def with_repo(self, filestore: RemoteStorageProtocol):
        if isinstance(filestore, Repo):
            filestore = filestore.file_store
        async with DatasetReplica.open(filestore, self) as replica:
            yield replica
    @asynccontextmanager
    async def with_table(self, table_name: str):
        yield ReplicatedTable(self.schema.get_table(table_name), self)

    @asynccontextmanager
    async def merge_context(self, in_repo: FileStore.Id, not_in_repo: FileStore.Id) -> AsyncGenerator[None]:
        union_branch_name = f"union-{min(in_repo, not_in_repo)}-{max(in_repo, not_in_repo)}-{self.name}"
        in_ref_branch = f"{in_repo}-{self.name}"
        not_in_ref_branch = f"{not_in_repo}-{self.name}"

        dolt = self.conn.dolt

        self.initialize_dataset_source(in_repo)
        self.initialize_dataset_source(not_in_repo)

        with dolt.maybe_create_branch(union_branch_name, in_ref_branch):
            try:
                dolt.merge(in_ref_branch)
                dolt.merge(not_in_ref_branch)
                yield
            finally:
                dolt.merge(not_in_ref_branch)

    
@dataclass
class ReplicatedTable(interface.ReplicatedTable):
    schema: FileTableSchema
    dataset: Dataset

    def diff_keys(self, in_repo: FileStore.Id, not_in_repo: FileStore.Id, filters: List[TableFilter], limit: Optional[int] = None) -> Iterable[Tuple[str, FileKey, TableRow, TableRow]]:
        dolt = self.dataset.conn.dolt
        union_branch_name = f"union-{min(in_repo, not_in_repo)}-{max(in_repo, not_in_repo)}-{self.dataset.name}"
        not_in_ref_branch = f"{not_in_repo}-{self.dataset.name}"
        query = diff_query(self.schema, filters)
        if limit is not None:
            query += " LIMIT %s"
            query_results = dolt.query(query, (not_in_ref_branch, union_branch_name, limit))
        else:
            query_results = dolt.query(query, (not_in_ref_branch, union_branch_name))
        # TODO: Wrap this in a helper function
        for (diff_type, annex_key, *key_parts) in query_results:
            to_key_parts = key_parts[:len(key_parts)//2]
            from_key_parts = key_parts[len(key_parts)//2:]
            to_table_row = {key: value for key, value in zip(self.schema.all_columns(), to_key_parts)}
            from_table_row = {key: value for key, value in zip(self.schema.all_columns(), from_key_parts)}
            yield (diff_type, FileKey.must_parse(annex_key), TableRow(to_table_row), TableRow(from_table_row))


    @asynccontextmanager
    async def with_repo(self, repo: FileStore.Id):
        yield TableReplica(repo, self.dataset, self.schema)

class DatasetReplica(interface.DatasetReplica):
    """
    The dataset as it exists on a specific repo. Every row in this dataset corresponds to a file on that repo.
    """
    _dataset: Dataset
    repo: FileStore.Id
    tables: Dict[str, TableReplica]

    @property
    @override
    def dataset(self) -> Dataset:
        return self._dataset

    def __init__(self, dataset: Dataset, repo: FileStore.Id):
        self._dataset = dataset
        self.repo = repo
        self.tables = {table.name: TableReplica(repo, dataset, table) for table in dataset.schema.tables}
        self.dataset.initialize_dataset_source(self.repo)

    def get_table(self, table_name: str) -> TableReplica:
        return self.tables[table_name]
    
    def get_tables(self) -> Iterable[TableReplica]:
        return self.tables.values()
    
    async def flush(self):
        for table in self.tables.values():
            await table.flush()

    @classmethod
    @asynccontextmanager
    async def open(cls, filestore: RemoteStorageProtocol, dataset: Dataset):
        await dataset.conn.flush()
        if not dataset.conn.local_only and filestore.uuid is not None and filestore.dolt_remote is not None:
            dataset.conn.dolt.pull_branch(f"{filestore.uuid}-{dataset.name}", filestore.dolt_remote, dataset.schema.empty_table_ref)
        yield cls(dataset, filestore.uuid)
        await dataset.conn.flush()
        if not dataset.conn.local_only and filestore.uuid is not None and filestore.dolt_remote is not None:
            dataset.conn.dolt.push_branch(f"{filestore.uuid}-{dataset.name}", filestore.dolt_remote, dataset.schema.empty_table_ref)

class TableReplica(interface.TableReplica):
    """A table that exists on mutliple remotes. Allows for batched operations against the Dolt database."""
    repo_id: FileStore.Id
    dataset: Dataset
    table: interface.ReplicatedTable
    urls: Dict[str, List[str]]
    # TODO: Instead of a list of pending inserts and removes, maintain a mapping of
    # key-value pairs. This allows us to correctly evaluate get_rows for non-flushed tables,
    # and ensures correct behavior when inserts and removes use the same key. However,
    # it requires knowledge of which columns are keys and which are values.
    # We'll need that knowledge when we want to diff secondary indexes anyway.
    added_rows: List[TableRow]
    removed_rows: List[TableRow]
    batch_size: int
    count: int
    time: float
    flush_hooks: List[Callable[[], Awaitable[None]]]
    schema: FileTableSchema
    branch_start_point: str

    def __new__(cls, repo_id: FileStore.Id, dataset: Dataset, schema: FileTableSchema):
        table_lookup_key = DatabaseConnection.TableLookupKey(repo_id, dataset.name, schema.name)
        if table_lookup_key in dataset.conn.tables:
            return dataset.conn.tables[table_lookup_key]
        self = super().__new__(cls)
        self.repo_id = repo_id
        self.dataset = dataset
        self.schema = schema
        self.table = ReplicatedTable(schema, dataset)
        self.flush_hooks = []
        self.added_rows = []
        self.removed_rows = []
        self.batch_size = 1000
        self.count = 0
        self.time = time.time()
        self.branch_start_point = dataset.schema.empty_table_ref
        dataset.conn.tables[table_lookup_key] = self
        return self

    def __init__(self, repo_id: FileStore.Id, dataset: Dataset, schema: FileTableSchema):
        pass

    @classmethod
    @asynccontextmanager
    async def new(cls, repo: FileStore.Id, dataset: Dataset, schema: FileTableSchema):
        yield cls(repo, dataset, schema)
    
    @property
    def dolt(self) -> DoltSqlServer:
        return self.dataset.conn.dolt

    async def increment_count(self):
        self.count += 1
        if self.count >= self.batch_size:
            await self.flush()
            self.count = 0

    async def insert(self, table_row: TableRow):
        self.added_rows.append(table_row)
        await self.increment_count()

    async def remove(self, table_row: TableRow):
        self.removed_rows.append(table_row)
        await self.increment_count()

    def add_flush_hook[**P](self, hook: Callable[P, Awaitable[None]], *args: P.args, **kwargs: P.kwargs) -> None:
        """Add a hook to be called when the cache is flushed."""
        self.flush_hooks.append(lambda: hook(*args, **kwargs))

    async def flush(self):
        """Flush the cache to the Dolt database and execute callbacks (typically for importing files into filestores)."""
        
        branch = f"{self.repo_id}-{self.dataset.name}"
        added_rows = [[row[key] for key in self.schema.all_columns()] for row in self.added_rows]
        removed_rows = [[row[key] for key in self.schema.key_columns] for row in self.removed_rows]
        with self.dolt.maybe_create_branch(branch, self.branch_start_point):
            # Execute the remove statement first in case we're replacing a row with the same primary key: insert should win.
            # But don't commit the transaction until both have executed, otherwise we could lose data if the insert doesn't finish.
            if removed_rows or added_rows:
                with self.dolt.transaction() as tx:
                    if removed_rows:
                        tx.execute(self.remove_sql(removed_rows), removed_rows)
                    if added_rows:
                        tx.executemany(self.insert_sql(), added_rows)

        for hook in self.flush_hooks:
            await hook()

        num_keys = len(self.added_rows)
        self.added_rows.clear()
        self.removed_rows.clear()

        new_now = time.time()
        elapsed_time = new_now - self.time
        logger.debug("added %d keys in %.2f seconds", num_keys, elapsed_time)
        self.time = new_now

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        await self.flush()
    
    def get_rows(self, *, columns: Iterable[str] = (), filters: Iterable[TableFilter] = ()) -> Iterable[TableRow]:
        if not columns:
            columns = self.schema.all_columns()
        query_sql = f"SELECT DISTINCT {', '.join(columns)} FROM `{self.dolt.db_name}/{self.repo_id}-{self.dataset.name}`.{self.schema.name}"
        if filters:
            query_sql += " WHERE " + " AND ".join([f"{f.column_name} = %s" for f in filters])
            params = tuple(f.column_value for f in filters)
        else:
            params = ()
        results = self.dolt.query(query_sql, params)
        for result in results:
            yield TableRow({key: value for (key, value) in zip(columns, result)})

    def remove_rows(self, *, filters: Iterable[TableFilter] = ()):
        """
        Removes all rows in the table that match the provided filters.
        """
        query_sql = f"DELETE FROM `{self.dolt.db_name}/{self.repo_id}-{self.dataset.name}`.{self.schema.name}"
        if filters:
            query_sql += " WHERE " + " AND ".join([f"{f.column_name} = %s" for f in filters])
            params = tuple(f.column_value for f in filters)
        else:
            params = ()
        self.dolt.execute(query_sql, params)

    def insert_sql(self) -> str:
        """
        Returns the SQL statement to insert a row into the table.
        """
        cols = ", ".join(self.schema.all_columns())
        placeholders = ", ".join(["%s"] * (len(self.schema.all_columns())))
        return f"REPLACE INTO {self.schema.name} ({cols}) VALUES ({placeholders})"
    
    def remove_sql(self, values: Iterable[Iterable[Any]]) -> str:
        """
        Returns the SQL statement to delete rows into the table.
        """
        sets = f"({','.join('%s' for _ in values)})"
        return f"DELETE FROM {self.schema.name} WHERE ({','.join(self.schema.key_columns)}) IN {sets}"
