#!/usr/bin/env python
# -*- coding: utf-8 -*-

import asyncio
from contextlib import asynccontextmanager
import contextlib
from dataclasses import dataclass, field
import logging
from typing import Dict, List

from dolt_annex.datatypes.collection import Collection
from dolt_annex.datatypes.common import TableRow
from dolt_annex.datatypes.file_stream import KeyedFileStream
from dolt_annex.datatypes.repo import Repo
from dolt_annex.datatypes.table import FileTableSchema
from dolt_annex.file_keys.base import FileKey
from dolt_annex.filestore.base import FileStore
from dolt_annex.filestore.cas import ContentAddressableStorage
from dolt_annex.replicated_db.interface import DatasetReplica, ReplicatedDataset, TableReplica

logger = logging.getLogger(__name__)

@dataclass
class CollectionTables:
    tables: List[TableReplica]

    async def insert(self, row: TableRow):
        for table in self.tables:
            await table.insert(row)

# Unlike the class in replicated_db that takes an ID and represents a single version of the DB (without the filstore)
# This class has the ability to do filestore operations
@dataclass
class ReplicaWriter:
    dataset: ReplicatedDataset
    dataset_replicas: dict[FileStore.Id, DatasetReplica]
    root_replica: DatasetReplica
    filestore: Repo
    collections: List[Collection]

    @classmethod
    @asynccontextmanager
    async def open(cls, dataset: ReplicatedDataset, filestore: Repo, collections: List[Collection]):
        dataset_replicas: dict[FileStore.Id, DatasetReplica] = {}
        async with contextlib.AsyncExitStack() as exit_stack:
            root_dataset_replica = await exit_stack.enter_async_context(dataset.with_repo(filestore))
            dataset_replicas[filestore.uuid] = root_dataset_replica
            for fs in filestore.file_store.all_children():
                if fs is filestore:
                    continue
                if fs.uuid is not None and fs.dolt_remote is not None:
                    dataset_replica = await exit_stack.enter_async_context(dataset.with_repo(fs))
                    dataset_replicas[fs.uuid] = dataset_replica

            for collection in collections:
                if collection.uuid is not None and collection.dolt_remote is not None:
                    dataset_replica = await exit_stack.enter_async_context(dataset.with_repo(collection))
                    dataset_replicas[collection.uuid] = dataset_replica
            writer = cls(dataset=dataset, dataset_replicas=dict(dataset_replicas), filestore=filestore, root_replica=root_dataset_replica, collections=collections)
            yield writer

    async def put_file(
        self,
        table_name: str,
        table_row: TableRow,
        data_source: KeyedFileStream,
    ) -> FileKey:
        file_key, filestore_ids = await self.filestore.put_file(data_source)
        table_row[self.schema(table_name).file_column] = file_key
        await self.insert_for_filestores(table_name, table_row, filestore_ids)
        return file_key

    async def insert_for_filestores(
        self,
        table_name: str,
        table_row: TableRow,
        filestore_ids: List[FileStore.Id],
    ) -> None:
        async with self.dataset.with_table(table_name) as table:
            for filestore_id in filestore_ids:
                async with table.with_repo(filestore_id) as table_replica:
                    await table_replica.insert(table_row)
            for collection in self.collections:
                async with table.with_repo(collection.uuid) as table_replica:
                    await table_replica.insert(table_row)

    async def insert(self, table_name: str, row: TableRow):
        await self.root_replica.get_table(table_name).insert(row)
        await self.insert_into_collections(table_name, row)

    async def insert_into_collections(self, table_name: str, row: TableRow):
        async with self.dataset.with_table(table_name) as table:
            for collection in self.collections:
                async with table.with_repo(collection.uuid) as table_replica:
                    await table_replica.insert(row)

    @property
    def uuid(self) -> FileStore.Id:
        return self.filestore.uuid

    def schema(self, table_name: str) -> FileTableSchema:
        return self.root_replica.get_table(table_name).schema
    
    _in_flight_keys: Dict[FileKey, asyncio.Future] = field(default_factory=dict)

    async def copy_row(self, table_name: str, from_repo: ContentAddressableStorage, table_row: TableRow, key: FileKey, ignore_missing: bool):
        logger.info("moving %s: %s", table_row, key)
        table_row[self.schema(table_name).file_column] = key
        table_replica = self.root_replica.get_table(table_name)
        if await self.filestore.exists(key):
            logger.debug("file %s already exists in destination filestore", key)
            # The file may have come from a different dataset, so we don't need to copy it.
            # We still record that we have a copy of it for this dataset.
            await table_replica.insert(table_row)
            return
        if ignore_missing and not await from_repo.exists(key):
            logger.debug("Missing file %s in source filestore, skipping due to --ignore-missing", key)
            return
        if key in self._in_flight_keys:
            task = self._in_flight_keys[key]
            await task
            await table_replica.insert(table_row)
        else:
            task = asyncio.create_task(self.put_file(
                table_name,
                table_row,
                from_repo.with_file_stream(key)
            ))
            self._in_flight_keys[key] = task
            await task
            del self._in_flight_keys[key]