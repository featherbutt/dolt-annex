#!/usr/bin/env python
# -*- coding: utf-8 -*-

import asyncio
from collections.abc import Iterable
import contextlib
import sys
from dataclasses import dataclass, field
from typing import Optional, TextIO

from dolt_annex.config.gallerydl_config import GalleryDLConfig
from dolt_annex.datatypes.repo import Repo
from dolt_annex.file_keys.base import FileKey
from dolt_annex.filestore.base import FileStore
from dolt_annex.gallery_dl_plugin.sources.base import GalleryDLSource, PostMetadata
from dolt_annex.replicated_db.interface import DatasetReplica, ReplicatedDataset
from dolt_annex.writer import CollectionTables, ReplicaWriter


@dataclass
class PendingSubmission:
    part: int
    put_future: asyncio.Future[tuple[FileKey, list[FileStore.Id]]]
    download_url: Optional[str] = None


@dataclass
class PendingPost:
    source: GalleryDLSource
    source_name: str
    post_id: str
    metadata: PostMetadata
    submissions: list[PendingSubmission] = field(default_factory=list)


@dataclass
class GalleryDLContext:
    """
    The context for managing interactions with dolt-annex from within the gallery-dl thread.
    """
    config: GalleryDLConfig
    repo: Repo
    dataset: ReplicatedDataset
    dataset_replica: DatasetReplica
    event_loop: asyncio.AbstractEventLoop
    writer: ReplicaWriter
    task_group: asyncio.TaskGroup
    exception: asyncio.Future[None]
    stdout: TextIO = sys.stdout
    submission_files_processed: int = 0
    submission_metadata_files_processed: int = 0
    post_metadata_files_processed: int = 0

    # Because gallery-dl is single-threaded, it will only write one file at a time.
    # We expect that files will be read by the dolt-annex thread faster than they are written
    # by the gallery-dl thread, but we use a semaphore as a precaution to limit the number of
    # in-flight files.
    semaphore: asyncio.Semaphore = field(default_factory=lambda: asyncio.Semaphore(4))
    abort_flag: bool = False
    pending_post: Optional[PendingPost] = None
    follow_up_urls: list[str] = field(default_factory=list)
    seen_follow_up_urls: set[str] = field(default_factory=set)
    downloaded_url_cache: dict[str, tuple[FileKey, list[FileStore.Id]]] = field(default_factory=dict)

    def enqueue_follow_up_urls(self, urls: Iterable[str]) -> None:
        for url in urls:
            if url not in self.seen_follow_up_urls:
                self.seen_follow_up_urls.add(url)
                self.follow_up_urls.append(url)

    def pop_follow_up_urls(self) -> list[str]:
        urls = list(self.follow_up_urls)
        self.follow_up_urls.clear()
        return urls

    def create_future(self) -> asyncio.Future:
        """Create a Future bound to the gallery-dl event loop (thread-safe)."""
        async def _make():
            return self.event_loop.create_future()
        return self.run(_make())

    def run(self, coro):
        """Run a coroutine in the gallery-dl event loop."""
        return asyncio.run_coroutine_threadsafe(coro, self.event_loop).result()

    def enqueue_task(self, coro):
        """Enqueue a coroutine to be run as a task in the gallery-dl event loop."""
        async def create_task():
            async with self.semaphore:
                self.task_group.create_task(coro)
        return asyncio.run_coroutine_threadsafe(create_task(), self.event_loop)

    @classmethod
    @contextlib.asynccontextmanager
    async def new(
        cls,
        dataset: ReplicatedDataset,
        config: GalleryDLConfig,
        repo: Repo,
        event_loop: asyncio.AbstractEventLoop,
    ):
        collections_submission_tables = []
        collections_metadata_tables = []
        async with (
            contextlib.AsyncExitStack() as exit_stack,
            asyncio.TaskGroup() as task_group,
        ):
            dataset_replica = await exit_stack.enter_async_context(dataset.with_repo(repo))
            submission_table_replica = dataset_replica.get_table("submissions")
            metadata_table_replica = dataset_replica.get_table("metadata")
            
            for collection in config.collections:
                collection_dataset = await exit_stack.enter_async_context(dataset.with_repo(collection))
                collections_submission_tables.append(collection_dataset.get_table("submissions"))
                collections_metadata_tables.append(collection_dataset.get_table("metadata"))
            collections_submission_tables=CollectionTables(collections_submission_tables)
            collections_metadata_tables=CollectionTables(collections_metadata_tables)
            writer = await exit_stack.enter_async_context(
                ReplicaWriter.open(dataset, repo, config.collections)
            )
            yield cls(
                config=config,
                repo=repo,
                dataset_replica=dataset_replica,
                event_loop=event_loop,
                task_group=task_group,
                dataset=dataset,
                exception=asyncio.Future(),
                writer=writer,
            )