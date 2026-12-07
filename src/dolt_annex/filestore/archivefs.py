#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
LevelDB is a filestore type that stores every file in a LevelDB key-value store,
with the file key as the key and the file contents as the value.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import AsyncExitStack, asynccontextmanager
import pathlib
import tarfile
from typing import AsyncGenerator, List, Optional
import uuid
from pydantic import InstanceOf
from typing_extensions import override
import logging

from fs.base import FS as FileSystem
import fs.osfs

from dolt_annex.datatypes.async_types import ReadableStream
from dolt_annex.datatypes.async_utils import await_or_enter
from dolt_annex.config.base import Config
from dolt_annex.datatypes.file_io import Path, async_open
from dolt_annex.datatypes.loader import Named
from dolt_annex.datatypes.locking import FailedToAcquireLock, LockManager, new_lock_manager
from dolt_annex.file_keys import FileKey
from dolt_annex.filestore.file_handles import ExistingFileHandle
from dolt_annex.datatypes.file_stream import KnownKeyFileStream, KeyedFileStream, known_key_source_nocheck
from dolt_annex.replicated_db.interface import ReplicatedDataset
from dolt_annex.util.tarfile_utils import TarFile

from .base import FileInfo, FileStore, FileStoreError, FileStoreModel

logger = logging.getLogger(__name__)

class ArchiveFS(FileStore):
    """
    ArchiveFS is a filestore that stores many files in a few archive files.

    It relies on a secondary filestore to map file keys to archive files and offsets within those files.

    This reduces the size of values in the secondary filestore.
    """
        
    file_system: FileSystem
    secondary: FileStore
    
    # A list of archived files that are open and available for writing.
    # put_file_object pops files before writing, and pushes them back after writing.
    available_archives: List[TarFile]
    exit_stack: AsyncExitStack
    max_archive_size: int
    append: bool

    writable_archives_dir: Path
    finalized_archives_dir: Path
    locks_dir: Path
    lock_manager: LockManager

    def __init__(
            self, *,
            model: ArchiveFSModel,
            file_system: FileSystem,
            secondary: FileStore,
            exit_stack: AsyncExitStack,
            max_archive_size: int,
            append: bool,
            readonly: bool,
    ):
        super().__init__(model)
        self.file_system = file_system
        self.secondary = secondary
        self.max_archive_size = max_archive_size

        self.writable_archives_dir = Path(self.file_system, "writable_archives")
        self.finalized_archives_dir = Path(self.file_system, "finalized_archives")
        self.locks_dir = Path(self.file_system, "locks")

        self.writable_archives_dir.mkdirs(exist_ok=True)
        self.finalized_archives_dir.mkdirs(exist_ok=True)
        self.locks_dir.mkdirs(exist_ok=True)

        self.lock_manager = new_lock_manager(self.locks_dir)
        self.available_archives = []
        self.exit_stack = exit_stack

        self.append = append
        self.readonly = readonly

    @asynccontextmanager
    async def get_archive_file_for_write(self) -> AsyncGenerator[TarFile, None]:
        # Attempt to acquire a lock on a "hot" archive file.
        if self.append:
            for archive_file in self.writable_archives_dir.children():
                try:
                    async with TarFile.new(self.lock_manager, archive_file) as archive:
                        yield archive
                        return
                except FailedToAcquireLock:
                    continue
        
        # If we cannot acquire a lock on any existing writable archive files, create a new one.
        while True:
            new_archive_file_name = f"{uuid.uuid4()}.tar"
            new_archive_file_path = self.writable_archives_dir / new_archive_file_name
            try:
                async with TarFile.new(self.lock_manager, new_archive_file_path) as archive:
                    yield archive
                    return
            except FailedToAcquireLock:
                continue

    @override
    async def put_file_object(self, data_source: KeyedFileStream, overwrite_existing: bool = False) -> FileStore.PutFileResult:
        if self.readonly:
            raise FileStoreError("Cannot write to a readonly ArchiveFS filestore.")
        # get an open archive file if possible, else create a new one.
        if self.available_archives:
            tarfile = self.available_archives.pop()
        else:
            tarfile = await self.exit_stack.enter_async_context(self.get_archive_file_for_write())
        async with data_source as in_fd:
            success, file_key, offset, file_size = await tarfile.addfile(input_fileobj=in_fd, file_key_producer=data_source.file_key(), exists=self.exists, overwrite_existing=overwrite_existing)
            if not success:
                self.available_archives.append(tarfile)
                return FileStore.PutFileResult(file_key=file_key, uuids=[])
            
            # TODO: We probably don't need to flush immediately after each write,
            # But there's no way to signal a flush for tests.

            tarfile.fd_sync.flush()
            secondary_value = f"{tarfile.path.name}:{offset}:{file_size}"
            _, uuids = await self.secondary.put_file_bytes(secondary_value.encode('utf-8'), file_key)

        if await tarfile.fd.tell() > self.max_archive_size:
            tarfile.close()
            tarfile.path.rename(self.finalized_archives_dir / tarfile.path.name)
        else:
            self.available_archives.append(tarfile)
        return FileStore.PutFileResult(file_key=file_key, uuids=list(uuids) + ([self.uuid] if self.uuid else []))


    @await_or_enter
    async def decode_secondary_value(self, file_key: FileKey, secondary_value_bytes: bytes) -> AsyncGenerator[ExistingFileHandle]:
        secondary_value = secondary_value_bytes.decode('utf-8')
        archive_file_name, offset_str, size_str = secondary_value.split(':')
        offset = int(offset_str)
        size = int(size_str)

        # Try to find the archive file in writable_archives_dir first, then finalized_archives_dir
        archive_file_path = self.writable_archives_dir / archive_file_name
        if not archive_file_path.exists():
            archive_file_path = self.finalized_archives_dir / archive_file_name

        archive_fd = archive_file_path.open_sync('rb')
        file_in_file = tarfile._FileInFile(archive_fd, offset, size, str(file_key), blockinfo=None)
        fd = await async_open(file_in_file)
        yield ExistingFileHandle(fd, FileInfo(size=size))
        await fd.close()
        archive_fd.close()
    
    @override
    @await_or_enter
    async def with_file_object(self, file_key: FileKey) -> AsyncGenerator[ExistingFileHandle]:
        file_bytes = await self.secondary.get_file_bytes(file_key)
        async with self.decode_secondary_value(file_key, file_bytes) as fd:
            yield fd

    @override
    async def get_files(self, prefix: bytes = b"") -> AsyncGenerator[KnownKeyFileStream]:
        async for kfs in self.secondary.get_files(prefix):
            async with kfs as value_opened:
                value_bytes = await value_opened.read()
                fd = self.decode_secondary_value(kfs.known_key, value_bytes)
                yield known_key_source_nocheck(fd, kfs.known_key)

    @override
    async def stat(self, file_key: FileKey) -> FileInfo:
        async with self.with_file_object(file_key) as file_obj:
            return file_obj.file_info

    @override
    async def fstat(self, file_obj: ReadableStream) -> FileInfo:
        if not isinstance(file_obj, ExistingFileHandle):
            raise TypeError("ArchiveFS.fstat was passed a file object that did not originate from this filestore.")

        return file_obj.file_info

    @override
    async def exists(self, file_key: FileKey) -> bool:
        return await self.secondary.exists(file_key)

    @override
    async def flush(self) -> None:
        await self.secondary.flush()

    @override
    async def create_alias(self, old_key: FileKey, new_key: FileKey) -> None:
        return await self.secondary.create_alias(old_key, new_key)

    @override
    def delete(self, key: FileKey) -> None:
        """
        Remove a file from a filestore. Note that this causes the filestore to "forget" about the file, but does not delete the file from the archive files.
        """
        self.secondary.delete(key)

    def all_children(self) -> Generator[FileStore]:
        """
        Returns a list of all filestores in the tree rooted at this filestore.
        """
        yield self
        yield from self.secondary.all_children()
class ArchiveFSModel(FileStoreModel):
    root: pathlib.Path | InstanceOf[FileSystem]
    secondary: Named[FileStoreModel]

    # DEPRECATED
    num_workers: int = 4

    # The maximum size of each archive file, in bytes.
    # If an archive file would exceed this size, a new archive file will be created.
    max_archive_size: int = 8 * (1 << 30)  # 8 GiB

    append: bool = False

    readonly: bool = False

    @override
    @asynccontextmanager
    async def open(self, config: Config) -> AsyncGenerator[ArchiveFS]:
        async with (
            self.secondary.open(config) as secondary_filestore,
            AsyncExitStack() as exit_stack
        ):
            if isinstance(self.root, pathlib.Path):
                self.root.mkdir(parents=True, exist_ok=True)
                file_system = fs.osfs.OSFS(str(self.root))
            else:
                file_system = self.root
            
            archive = ArchiveFS(
                model=self,
                file_system=file_system,
                secondary=secondary_filestore,
                exit_stack=exit_stack,
                max_archive_size=self.max_archive_size,
                append=self.append,
                readonly=self.readonly
            )
            yield archive
            
    @override
    def type_name(self) -> str:
        """Get the type name of the filestore. Used in tests."""
        return f"ArchiveFS({self.secondary.type_name()})"
