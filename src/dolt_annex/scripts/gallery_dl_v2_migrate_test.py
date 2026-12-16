#!/usr/bin/env python
# -*- coding: utf-8 -*-

import warnings

import pytest

from dolt_annex.datatypes.async_utils import as_acm
from dolt_annex.datatypes.common import TableRow
from dolt_annex.datatypes.table import DatasetSchema, FileTableSchema
from dolt_annex.file_keys.base import Sha256HSe
from dolt_annex.gallery_dl_plugin import make_default_schema
from dolt_annex.replicated_db.dolt import DatabaseConnection
from dolt_annex.util.test_util import EnvironmentForTest, run


def create_v1_schema_branch(init_dolt, branch_name: str = "gallery-dl-v1") -> None:
    """Create a Dolt branch with the legacy v1 gallery-dl schema."""
    init_dolt("checkout", "-b", branch_name, "gallery-dl")
    init_dolt("sql", "-q", "DROP TABLE submissions;")
    init_dolt("sql", "-q", "DROP TABLE metadata;")
    init_dolt(
        "sql",
        "-q",
        """
        CREATE TABLE metadata (
            source varchar(1000) NOT NULL,
            id int NOT NULL,
            updated varchar(100) NOT NULL,
            annex_key varchar(1000) NOT NULL,
            PRIMARY KEY (source, id, updated)
        );
        """,
    )
    init_dolt(
        "sql",
        "-q",
        """
        CREATE TABLE submissions (
            source varchar(1000) NOT NULL,
            id int NOT NULL,
            updated varchar(100) NOT NULL,
            part int NOT NULL,
            annex_key varchar(1000) NOT NULL,
            PRIMARY KEY (source, id, updated, part)
        );
        """,
    )
    init_dolt("add", ".")
    init_dolt("commit", "-m", "Create v1 gallery-dl schema")
    init_dolt("checkout", "gallery-dl")


@pytest.mark.asyncio
async def test_gallery_dl_v2_migrate(init_dolt, setup: EnvironmentForTest):
    """
    Verify that gallery_dl_v2_migrate migrates all rows from the legacy v1 schema
    to the v2 schema without truncating results or emitting unbuffered cursor warnings.
    """
    create_v1_schema_branch(init_dolt)

    old_dataset_schema = DatasetSchema(
        name="gallery-dl-old",
        tables=[
            FileTableSchema(
                name="submissions",
                key_columns=["source", "id", "updated", "part"],
                file_column="annex_key",
            ),
            FileTableSchema(
                name="metadata",
                key_columns=["source", "id", "updated"],
                file_column="annex_key",
            ),
        ],
        empty_table_ref="gallery-dl-v1",
    )
    new_dataset_schema = make_default_schema("gallery-dl-new")

    meta_1_v1 = str(Sha256HSe.from_bytes(b"metadata-1-v1", "json"))
    meta_1_v2 = str(Sha256HSe.from_bytes(b"metadata-1-v2", "json"))
    meta_2 = str(Sha256HSe.from_bytes(b"metadata-2", "json"))
    meta_3 = str(Sha256HSe.from_bytes(b"metadata-3-no-submissions", "json"))

    sub_1_v1_p1 = str(Sha256HSe.from_bytes(b"submission-1-v1-p1", "png"))
    sub_1_v2_p1 = str(Sha256HSe.from_bytes(b"submission-1-v2-p1", "png"))
    sub_2_p1 = str(Sha256HSe.from_bytes(b"submission-2-p1", "png"))
    sub_2_p2 = str(Sha256HSe.from_bytes(b"submission-2-p2", "png"))

    async with (
        DatabaseConnection.open(setup.config) as conn,
        as_acm(conn.open_dataset(old_dataset_schema)) as old_dataset,
        old_dataset.with_repo(setup.local_repo) as old_replica,
    ):
        old_metadata = old_replica.get_table("metadata")
        old_submissions = old_replica.get_table("submissions")

        await old_metadata.insert(TableRow({"source": "test", "id": 1, "updated": "100", "annex_key": meta_1_v1}))
        await old_metadata.insert(TableRow({"source": "test", "id": 1, "updated": "200", "annex_key": meta_1_v2}))
        await old_metadata.insert(TableRow({"source": "test", "id": 2, "updated": "150", "annex_key": meta_2}))
        await old_metadata.insert(TableRow({"source": "other", "id": 10, "updated": "300", "annex_key": meta_3}))

        await old_submissions.insert(
            TableRow({"source": "test", "id": 1, "updated": "100", "part": 1, "annex_key": sub_1_v1_p1})
        )
        await old_submissions.insert(
            TableRow({"source": "test", "id": 1, "updated": "200", "part": 1, "annex_key": sub_1_v2_p1})
        )
        await old_submissions.insert(
            TableRow({"source": "test", "id": 2, "updated": "150", "part": 1, "annex_key": sub_2_p1})
        )
        await old_submissions.insert(
            TableRow({"source": "test", "id": 2, "updated": "150", "part": 2, "annex_key": sub_2_p2})
        )

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        await run(
            args=[
                "dolt-annex",
                "script",
                "gallery_dl_v2_migrate",
                "--",
                "--old-dataset",
                "gallery-dl-old",
                "--new-dataset",
                "gallery-dl-new",
            ],
        )

    async with (
        DatabaseConnection.open(setup.config) as conn,
        as_acm(conn.open_dataset(new_dataset_schema)) as new_dataset,
        new_dataset.with_repo(setup.local_repo) as new_replica,
    ):
        new_metadata_rows = list(new_replica.get_table("metadata").get_rows())
        new_submission_rows = list(new_replica.get_table("submissions").get_rows())

    expected_metadata = {
        ("test", 1, meta_1_v1),
        ("test", 1, meta_1_v2),
        ("test", 2, meta_2),
        ("other", 10, meta_3),
    }
    actual_metadata = {(row["source"], row["id"], row["file_key"]) for row in new_metadata_rows}
    assert actual_metadata == expected_metadata

    expected_submissions = {
        ("test", 1, meta_1_v1, 1, sub_1_v1_p1),
        ("test", 1, meta_1_v2, 1, sub_1_v2_p1),
        ("test", 2, meta_2, 1, sub_2_p1),
        ("test", 2, meta_2, 2, sub_2_p2),
    }
    actual_submissions = {
        (row["source"], row["id"], row["metadata_file_key"], row["part"], row["submission_file_key"])
        for row in new_submission_rows
    }
    assert actual_submissions == expected_submissions


@pytest.mark.asyncio
async def test_gallery_dl_v2_migrate_across_flush_batches(init_dolt, setup: EnvironmentForTest):
    """
    Verify that migrating more rows than TableReplica.batch_size (1000) works cleanly
    when batched writes flush while iterating over the source tables.
    """
    create_v1_schema_branch(init_dolt)

    old_dataset_schema = DatasetSchema(
        name="gallery-dl-old-large",
        tables=[
            FileTableSchema(
                name="submissions",
                key_columns=["source", "id", "updated", "part"],
                file_column="annex_key",
            ),
            FileTableSchema(
                name="metadata",
                key_columns=["source", "id", "updated"],
                file_column="annex_key",
            ),
        ],
        empty_table_ref="gallery-dl-v1",
    )
    new_dataset_schema = make_default_schema("gallery-dl-new-large")

    num_rows = 1050
    async with (
        DatabaseConnection.open(setup.config) as conn,
        as_acm(conn.open_dataset(old_dataset_schema)) as old_dataset,
        old_dataset.with_repo(setup.local_repo) as old_replica,
    ):
        old_metadata = old_replica.get_table("metadata")
        old_submissions = old_replica.get_table("submissions")
        for i in range(num_rows):
            meta_key = str(Sha256HSe.from_bytes(f"meta-{i}".encode(), "json"))
            sub_key = str(Sha256HSe.from_bytes(f"sub-{i}".encode(), "png"))
            await old_metadata.insert(TableRow({"source": "test", "id": i, "updated": "1", "annex_key": meta_key}))
            await old_submissions.insert(
                TableRow({"source": "test", "id": i, "updated": "1", "part": 1, "annex_key": sub_key})
            )

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        await run(
            args=[
                "dolt-annex",
                "script",
                "gallery_dl_v2_migrate",
                "--",
                "--old-dataset",
                "gallery-dl-old-large",
                "--new-dataset",
                "gallery-dl-new-large",
            ],
        )

    async with (
        DatabaseConnection.open(setup.config) as conn,
        as_acm(conn.open_dataset(new_dataset_schema)) as new_dataset,
        new_dataset.with_repo(setup.local_repo) as new_replica,
    ):
        new_metadata_rows = list(new_replica.get_table("metadata").get_rows())
        new_submission_rows = list(new_replica.get_table("submissions").get_rows())

    assert len(new_metadata_rows) == num_rows
    assert len(new_submission_rows) == num_rows
