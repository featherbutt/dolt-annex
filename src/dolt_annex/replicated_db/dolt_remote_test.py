#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""Tests for pulling and pushing dataset replicas to the Dolt remote configured on a filestore."""

import pathlib

from plumbum import local
import pytest

from dolt_annex.config.base import Config
from dolt_annex.datatypes.async_utils import as_acm
from dolt_annex.datatypes.common import TableRow
from dolt_annex.datatypes.repo import Repo
from dolt_annex.file_keys import Sha256E
from dolt_annex.filestore.base import FileStoreModel
from dolt_annex.replicated_db.dolt import DatabaseConnection, Dataset
from dolt_annex.replicated_db.interface import DatasetReplica, ReplicatedDataset, TableReplica
from dolt_annex.util.test_util import EnvironmentForTest, test_dataset_schema

REMOTE = "origin"
TABLE = "test_table"

@pytest.fixture
def remote_url(temp_dir: pathlib.Path) -> str:
    return f"file://{temp_dir / 'remote'}"

@pytest.fixture
def init_dolt_remote(remote_url: str, init_dolt):
    init_dolt('remote', 'add', 'origin', remote_url)
    init_dolt('push', 'origin', 'test_dataset')
    yield init_dolt

def _other_machine_commit(temp_dir: pathlib.Path, branch: str, path: str) -> None:
    """Simulate a second machine that inserts a row and pushes the branch to the remote."""
    other_dir = temp_dir / "other"

    if not other_dir.exists():
        local.cmd.dolt("clone", f"file://{temp_dir / 'remote'}", str(other_dir))
    dolt = local.cmd.dolt.with_cwd(other_dir)
    dolt("config", "--local", "--add", "user.name", "other")
    dolt("config", "--local", "--add", "user.email", "other@localhost")
    dolt("checkout", branch)
    dolt("sql", "-q", f"INSERT INTO {TABLE} (path, file_key) VALUES ('{path}', 'other')")
    dolt("add", ".")
    dolt("commit", "-m", f"other machine adds {path}")
    dolt("push", REMOTE, branch)

def get_remote_rows(temp_dir: pathlib.Path, branch: str) -> set[str]:
    """Return the rows in the table as seen by the remote."""
    # Clone the remote if we haven't already.
    other_dir = temp_dir / "other"
    if not other_dir.exists():
        local.cmd.dolt("clone", f"file://{temp_dir / 'remote'}", str(other_dir))
    dolt = local.cmd.dolt.with_cwd(other_dir)
    dolt("fetch", REMOTE)
    dolt("reset", "--hard", f"{REMOTE}/{branch}")
    output = dolt("sql", "-r", "csv", "-q", f"SELECT path FROM {TABLE}")
    return {line.strip() for line in output.splitlines()[1:] if line.strip()}

def get_local_rows(replica: TableReplica) -> set[str]:
    return {row["path"] for row in replica.get_rows(columns=["path"])}

async def _insert(replica: TableReplica, path: str) -> None:
    await replica.insert(TableRow({"path": path, "file_key": Sha256E.from_bytes(path.encode())}))

async def _seed_remote(conn, dataset: ReplicatedDataset, temp_dir: pathlib.Path, branch: str, local_filestore_model: FileStoreModel) -> None:
    """Create the branch on the remote by pushing an initial row from the local replica."""
    # For this to work, we need to flush the connection
    async with dataset.with_repo(local_filestore_model) as dataset_replica:
        await _insert(dataset_replica.get_table(TABLE), "a")
    
    assert get_remote_rows(temp_dir, branch) == {"a"}


@pytest.mark.asyncio
async def test_pull_on_open_and_push_on_close(
    temp_dir: pathlib.Path,
    test_config: Config,
    setup: EnvironmentForTest,
    local_filestore_model: FileStoreModel,
    local_uuid,
    init_dolt_remote,
):
    local_filestore_model.dolt_remote = REMOTE
    branch = f"{local_uuid}-{test_dataset_schema.name}"
    async with (
        DatabaseConnection.open(test_config) as conn,
        as_acm(conn.open_dataset(test_dataset_schema)) as dataset,
        Repo.open(test_config, local_filestore_model) as repo
    ):
        await _seed_remote(conn, dataset, temp_dir, branch, local_filestore_model)

        # Another machine adds a row. Opening the replica should pull it.
        _other_machine_commit(temp_dir, branch, "b")
        async with dataset.with_repo(local_filestore_model) as replica:
            assert get_local_rows(replica.get_table(TABLE)) == {"a", "b"}

        # Opening and closing without modification has no effect on the remote.
        async with dataset.with_repo(local_filestore_model):
            pass
        assert get_remote_rows(temp_dir, branch) == {"a", "b"}

        # A modification is pushed on close.
        async with dataset.with_repo(local_filestore_model) as replica:
            await _insert(replica.get_table(TABLE), "c")
        assert get_remote_rows(temp_dir, branch) == {"a", "b", "c"}


@pytest.mark.asyncio
async def test_push_merges_concurrent_remote_changes(
    temp_dir: pathlib.Path,
    test_config: Config,
    setup: EnvironmentForTest,
    local_filestore_model: FileStoreModel,
    init_dolt_remote,
):
    local_filestore_model.dolt_remote = REMOTE
    branch = f"{local_filestore_model.uuid}-{test_dataset_schema.name}"
    async with (
        DatabaseConnection.open(test_config) as conn,
        as_acm(conn.open_dataset(test_dataset_schema)) as dataset,
    ):
        await _seed_remote(conn, dataset, temp_dir, branch, local_filestore_model)

        async with dataset.with_repo(local_filestore_model) as replica:
            # Remote changes after we opened the replica, so our push will merge those changes before pushing.
            _other_machine_commit(temp_dir, branch, "b")
            await _insert(replica.get_table(TABLE), "c")

        assert get_local_rows(replica.get_table(TABLE)) == {"a", "b", "c"}

@pytest.mark.asyncio
async def test_local_flag_skips_remote_operations(
    temp_dir: pathlib.Path,
    test_config: Config,
    setup: EnvironmentForTest,
    local_filestore_model: FileStoreModel,
    local_uuid,
    init_dolt_remote,
):
    local_filestore_model.dolt_remote = REMOTE
    branch = f"{local_filestore_model.uuid}-{test_dataset_schema.name}"
    async with (
        DatabaseConnection.open(test_config) as conn,
        as_acm(conn.open_dataset(test_dataset_schema)) as dataset,
    ):
        await _seed_remote(conn, dataset, temp_dir, branch, local_filestore_model)
    _other_machine_commit(temp_dir, branch, "b")

    test_config.local_only = True
    async with (
        DatabaseConnection.open(test_config) as conn,
        as_acm(conn.open_dataset(test_dataset_schema)) as dataset,
    ):
        async with dataset.with_repo(local_filestore_model) as replica:
            # The remote row was not pulled.
            assert get_local_rows(replica.get_table(TABLE)) == {"a"}
            await _insert(replica.get_table(TABLE), "x")

        # The local change was not pushed.
        assert get_remote_rows(temp_dir, branch) == {"a", "b"}
