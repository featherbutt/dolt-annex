#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
Helper functions that gallery-dl postprocessors can use to format data for dolt-annex.
"""

import copy
import json
import sys
from typing import Dict, Optional
import gallery_dl
from typing_extensions import Any

from gallery_dl.util import json_default

from dolt_annex.datatypes.errors import DoltAnnexApplicationError
from dolt_annex.datatypes.file_io import Pipe, SyncPipeWriter
from dolt_annex.file_keys.base import FileKey, Sha256E
from dolt_annex.filestore.base import FileStore
from dolt_annex.datatypes.file_stream import bytes_file_source, file_source
from dolt_annex.gallery_dl_plugin.context import PendingPost, PendingSubmission
from dolt_annex.gallery_dl_plugin.sources.base import FileMetadata, PostMetadata
from dolt_annex.replicated_db.interface import TableFilter

from dolt_annex.datatypes import TableRow

from dolt_annex.gallery_dl_plugin import _gallery_dl_context
from dolt_annex.writer import ReplicaWriter

from .sources import GalleryDLSource, get_source


def snapshot_post_metadata(metadata: PostMetadata) -> PostMetadata:
    """Copy serializable post fields plus _id, skipping gallery-dl's private internal objects."""
    return PostMetadata({
        k: copy.deepcopy(v)
        for k, v in metadata.items()
        if not k.startswith("_") or k == "_id"
    })


def gallery_dl_post(metadata: PostMetadata):
    """The entrypoint for 'post' postprocessor hooks (run at the start of a batch of related downloads)"""
    context = _gallery_dl_context.get()
    if context.abort_flag:
        sys.exit(1)

    try:
        category = metadata["category"]
        subcategory = metadata["subcategory"]
        source = get_source(category, subcategory)

        source.format_post_metadata(metadata)
        if source.defer_post_metadata(metadata):
            context.pending_post = PendingPost(
                source=source,
                source_name=source.source_name_for_metadata(metadata),
                post_id=str(metadata["_id"]),
                metadata=snapshot_post_metadata(metadata),
            )
            return

        context.run(insert_metadata(metadata, source, context.writer))
        context.post_metadata_files_processed += 1
        context.enqueue_follow_up_urls(source.follow_up_urls(metadata))
    except DoltAnnexApplicationError as e:
        context.exception.set_exception(e)
        raise gallery_dl.exception.TerminateExtraction()


def gallery_dl_post_after(metadata: PostMetadata):
    """The entrypoint for 'post-after' postprocessor hooks (run after all files in a post finish)"""
    context = _gallery_dl_context.get()
    pending = context.pending_post
    if pending is None:
        return
    context.pending_post = None

    try:
        context.run(finalize_pending_post(pending))
    except DoltAnnexApplicationError as e:
        context.exception.set_exception(e)
        raise gallery_dl.exception.TerminateExtraction()


async def finalize_pending_post(pending: PendingPost):
    context = _gallery_dl_context.get()
    metadata_file_key = await insert_metadata(pending.metadata, pending.source, context.writer)
    context.post_metadata_files_processed += 1

    for sub in pending.submissions:
        file_key, filestore_ids = await sub.put_future
        if sub.download_url:
            context.downloaded_url_cache[sub.download_url] = (file_key, filestore_ids)
        row = TableRow({
            "source": pending.source_name,
            "id": pending.post_id,
            "metadata_file_key": metadata_file_key,
            "part": sub.part,
            "submission_file_key": file_key,
        })
        await context.writer.insert_for_filestores("submissions", row, filestore_ids)

    context.enqueue_follow_up_urls(pending.source.follow_up_urls(pending.metadata))


def serialize_metadata(metadata: Dict[str, Any], source: GalleryDLSource):
    source.format_post_metadata(metadata)
    public_metadata = {k: v for k, v in metadata.items() if not source.exclude_field(k)}

    return json.dumps(
        public_metadata,
        ensure_ascii=False,
        sort_keys=True,
        indent=4,
        default=json_default,
    ).encode("utf-8") + b"\n"


async def insert_metadata(metadata: Dict[str, Any], source: GalleryDLSource, writer: ReplicaWriter):
    metadata_bytes = serialize_metadata(metadata, source)

    table_row = TableRow({"source": source.source_name_for_metadata(metadata), "id": metadata["_id"]})

    file_key = await writer.put_file("metadata", table_row, bytes_file_source(metadata_bytes, Sha256E, extension="json"))
    metadata["_metadata_file_key"] = file_key
    return file_key


def _select_key_type(source: GalleryDLSource, metadata: FileMetadata) -> type[FileKey]:
    for key in source.keys_from_metadata(metadata):
        if isinstance(key, FileKey):
            return type(key)
    return Sha256E


def gallery_dl_prepare(metadata: FileMetadata):
    """The entrypoint for 'prepare' postprocessor hooks (run before downloading the file)"""
    context = _gallery_dl_context.get()
    try:
        category = metadata["category"]
        subcategory = metadata["subcategory"]
        source = get_source(category, subcategory)
        source_name = source.source_name_for_metadata(metadata)
        context.stdout.write(f"Downloading post {metadata['_id']}...")

        source.format_file_metadata(metadata)
        pending = context.pending_post
        if pending is not None:
            source.collect_file_metadata(pending.metadata, metadata)
            page_number = source.page_number(metadata)
            metadata["_page_number"] = page_number

            if context.config.skip_download:
                metadata["_skip"] = 1
                context.stdout.write("Skipped\n")
                return

            download_url = source.download_url_for_metadata(metadata)
            if (reused := context.run(_check_skip_deferred(source, source_name, metadata, page_number))) is not None:
                put_future = context.create_future()
                context.event_loop.call_soon_threadsafe(put_future.set_result, reused)
                pending.submissions.append(
                    PendingSubmission(part=page_number, put_future=put_future, download_url=download_url)
                )
                metadata["_skip"] = 1
                context.stdout.write("Skipped\n")
                return

            key_type = _select_key_type(source, metadata)

            def custom_open_deferred(self, mode):
                pipe = Pipe(context.event_loop)
                writer = SyncPipeWriter(pipe)
                put_future = context.create_future()
                pending.submissions.append(
                    PendingSubmission(part=page_number, put_future=put_future, download_url=download_url)
                )

                async def _put():
                    try:
                        result = await context.repo.put_file(
                            file_source(pipe.open(), key_type, extension=metadata["extension"])
                        )
                        if not put_future.done():
                            put_future.set_result(result)
                    except BaseException as exc:
                        if not put_future.done():
                            put_future.set_exception(exc)
                        raise

                context.enqueue_task(_put())
                return writer

            from gallery_dl.path import PathFormat
            PathFormat.open = custom_open_deferred
            return

        if check_skip(source, metadata):
            metadata["_skip"] = 1
            context.stdout.write("Skipped\n")
        else:
            insert_row = TableRow({
                "source": source_name,
                "id": metadata["_id"],
                "metadata_file_key": metadata["_metadata_file_key"],
                "part": source.page_number(metadata),
            })
            key_type = _select_key_type(source, metadata)

            def custom_open(self, mode):
                pipe = Pipe(context.event_loop)
                writer = SyncPipeWriter(pipe)
                context.enqueue_task(
                    context.writer.put_file(
                        "submissions",
                        insert_row,
                        file_source(pipe.open(), key_type, extension=metadata["extension"]),
                    )
                )
                return writer

            from gallery_dl.path import PathFormat
            PathFormat.open = custom_open
    except DoltAnnexApplicationError as e:
        context.exception.set_exception(e)
        raise gallery_dl.exception.TerminateExtraction()


async def _check_skip_deferred(
    source: GalleryDLSource,
    source_name: str,
    metadata: FileMetadata,
    page_number: int,
) -> Optional[tuple[FileKey, list[FileStore.Id]]]:
    context = _gallery_dl_context.get()
    repo = context.repo
    writer = context.writer

    for row in writer.root_replica.get_table("metadata").get_rows(filters=[
        TableFilter("source", source_name),
        TableFilter("id", metadata["_id"]),
    ]):
        metadata_file_key = FileKey.must_parse(row["file_key"])
        metadata_bytes = await repo.file_store.get_file_bytes(metadata_file_key)
        existing_metadata = json.loads(metadata_bytes)
        if source.assume_same_file(metadata, existing_metadata, page_number):
            submission_row = writer.root_replica.get_table("submissions").get_row(filters=[
                TableFilter("source", source_name),
                TableFilter("id", metadata["_id"]),
                TableFilter("metadata_file_key", metadata_file_key),
                TableFilter("part", page_number),
            ])
            if submission_row is not None:
                return (FileKey.must_parse(submission_row["submission_file_key"]), [repo.uuid])
    return None


def check_skip(source: GalleryDLSource, metadata: FileMetadata) -> bool:
    """Check whether we should skip downloading this file."""
    # First, check whether we already have the file in the annex.

    context = _gallery_dl_context.get()
    repo = context.repo
    writer = context.writer
    source_name = source.source_name_for_metadata(metadata)

    # First, if the --skip-download flag is set, we skip all downloads.
    if context.config.skip_download:
        return True

    page_number = source.page_number(metadata)
    metadata["_page_number"] = page_number
    filters = [
        TableFilter("source", source_name),
        TableFilter("id", metadata["_id"]),
        TableFilter("metadata_file_key", metadata["_metadata_file_key"]),
        TableFilter("part", page_number),
    ]
    if (row := writer.root_replica.get_table("submissions").get_row(filters=filters)):
        # We already have this file, skip it. (But add it to collections)
        context.run(writer.insert_into_collections("submissions", row))
        return True

    # If this exact media URL was already downloaded earlier in the same run (e.g. a post
    # whose canonical image page is being fetched as a follow-up), reuse its FileKey.
    if (download_url := source.download_url_for_metadata(metadata)) and (
        cached := context.downloaded_url_cache.get(download_url)
    ) is not None:
        cached_file_key, cached_filestore_ids = cached
        row = TableRow({
            "source": source_name,
            "id": metadata["_id"],
            "metadata_file_key": metadata["_metadata_file_key"],
            "part": page_number,
            "submission_file_key": cached_file_key,
        })
        context.run(writer.insert_for_filestores("submissions", row, cached_filestore_ids))
        return True

    # Alternatively, if the source provides a hash in the metadata, we can check to see
    # Whether a file with that hash already exists in the filestore. If it does, we
    # make a task to insert a record into the table, and then skip.

    async def get_files_coro() -> bool:
        has_keys_in_metadata = False
        for key_prefix in source.keys_from_metadata(metadata):
            has_keys_in_metadata = True
            try:
                async for data_source in repo.get_files(bytes(key_prefix)):
                    row = TableRow({
                        "source": source_name,
                        "id": metadata["_id"],
                        "metadata_file_key": metadata["_metadata_file_key"],
                        "part": page_number,
                    })

                    await writer.put_file("submissions", row, data_source)
                    return True
            except FileStore.GetFilesNotImplementedError:
                pass

        if not has_keys_in_metadata:
            # If the source doesn't contain file hashes, it might contain other information
            # That can tell us if the submission is unchanged from a previous version.
            for row in writer.root_replica.get_table("metadata").get_rows(filters=[
                TableFilter("source", source_name),
                TableFilter("id", metadata["_id"]),
            ]):
                metadata_file_key = FileKey.must_parse(row["file_key"])
                metadata_bytes = await repo.file_store.get_file_bytes(metadata_file_key)
                existing_metadata = json.loads(metadata_bytes)
                if source.assume_same_file(metadata, existing_metadata, page_number):
                    submission_row = writer.root_replica.get_table("submissions").get_row(filters=[
                        TableFilter("source", source_name),
                        TableFilter("id", metadata["_id"]),
                        TableFilter("metadata_file_key", metadata_file_key),
                        TableFilter("part", page_number),
                    ])
                    if submission_row is not None:
                        row = TableRow({
                            "source": source_name,
                            "id": metadata["_id"],
                            "metadata_file_key": metadata["_metadata_file_key"],
                            "part": page_number,
                            "submission_file_key": submission_row["submission_file_key"],
                        })
                        # TODO: The Repo could have child Filestores with their own IDs.
                        # Obtain all the filestore Ids in the tree that have this key and update all of them.
                        await writer.insert("submissions", row)
                        return True
        return False

    return context.run(get_files_coro())


def gallery_dl_after(metadata: dict[str, Any]):
    """The entrypoint for 'after' postprocessor hooks (run after downloading the file)"""
    context = _gallery_dl_context.get()
    try:
        category = metadata["category"]
        subcategory = metadata["subcategory"]
        source = get_source(category, subcategory)
        gallery_dl_import(source, metadata)
        context.stdout.write("Done\n")
    except DoltAnnexApplicationError as e:
        context.exception.set_exception(e)
        raise gallery_dl.exception.TerminateExtraction()


def gallery_dl_import(source: GalleryDLSource, metadata: dict):
    """Import the submission file and its metadata into the dolt-annex dataset."""
    context = _gallery_dl_context.get()
    context.submission_files_processed += 1
