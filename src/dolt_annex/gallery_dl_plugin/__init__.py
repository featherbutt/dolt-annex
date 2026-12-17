#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
gallery-dl integration for dolt-annex.
"""

import asyncio
from collections.abc import Sequence
import contextlib
import contextvars
from dataclasses import dataclass
import logging
import shutil
import sys
from pathlib import Path

import gallery_dl

from dolt_annex.config.base import Config
from dolt_annex.config.gallerydl_config import GalleryDLConfig
from dolt_annex.gallery_dl_plugin.context import GalleryDLContext
from dolt_annex.interactive.ensure_gallery_dl_config import gallery_dl_config_file_location


from dolt_annex.datatypes.file_io import DevNull
from dolt_annex.datatypes.repo import Repo
from dolt_annex.datatypes.table import DatasetSchema, FileTableSchema
from dolt_annex.replicated_db.dolt import Dataset

config_path = Path(__file__).parent / "gallery_dl_config.json"
skip_db_path = Path(__file__).parent / "skip.sqlite3"

gdl_args = [ "gallery-dl", "--config", str(config_path), "--warning" ]

_gallery_dl_context = contextvars.ContextVar[GalleryDLContext]("gallery_dl_context")

logger = logging.getLogger(__name__)

@contextlib.contextmanager
def with_gallery_dl_context(context: GalleryDLContext):
    token = _gallery_dl_context.set(context)
    try:
        yield
    finally:
        _gallery_dl_context.reset(token)

def make_default_schema(dataset_name: str) -> DatasetSchema:
    return DatasetSchema(
        name=dataset_name,
        tables=[
            FileTableSchema(
                name="submissions",
                key_columns=["source", "id", "metadata_file_key", "part", "submission_file_key"],
                file_column="submission_file_key",
            ),
            FileTableSchema(
                name="metadata",
                key_columns=["source", "id", "file_key"],
                file_column="file_key",
            ),
        ],
        empty_table_ref="gallery-dl",
    )

def load_or_create_dataset_schema(dataset_name: str) -> DatasetSchema:
    dataset_schema = DatasetSchema.load(dataset_name)
    if not dataset_schema:
        # Initialize the dataset if it doesn't exist
        logger.info("Dataset %s not found, creating with default schema.", dataset_name)
        dataset_schema = make_default_schema(dataset_name)
        dataset_schema.save()
    return dataset_schema

@dataclass
class GalleryDLOutput:
    submission_files_processed: int = 0
    submission_metadata_files_processed: int = 0
    post_metadata_files_processed: int = 0
    exit_code: int = 0

async def run_gallery_dl(
    config: Config,
    repo: Repo,
    dataset: Dataset,
    *args,
    username: str | None = None,
    password: str | None = None,
    ignore_default_config: bool = False,
    extra_config_paths: Sequence[Path] = (),
) -> GalleryDLOutput:
    def gdl_log_level_flags(log_level: str) -> list[str]:
        match log_level.upper():
            case "WARNING":
                return ["--warning"]
            case "ERROR", "CRITICAL":
                return ["--quiet"]
            case "DEBUG":
                return ["--verbose"]
            case "INFO":
                return []
            case _:
                return []

    gallery_dl_config: GalleryDLConfig = config.gallery_dl
    base_args = ["gallery-dl"]
    if ignore_default_config:
        base_args.append("--ignore-config")
    base_args += gdl_args[1:] + gdl_log_level_flags(config.log_level)
    if not ignore_default_config and gallery_dl_config_file_location.exists():
        base_args += ["--config", str(gallery_dl_config_file_location)]
    for extra_config_path in extra_config_paths:
        base_args += ["--config", str(extra_config_path)]
    if username:
        base_args += ["--username", username]
    if password:
        base_args += ["--password", password]
    old_argv = sys.argv

    if not Path("skip.sqlite3").exists():
        shutil.copy(skip_db_path, "skip.sqlite3")

    from gallery_dl.path import PathFormat
    original_path_format_open = PathFormat.open

    exit_code = 0
    loop = asyncio.get_running_loop()
    try:
        async with (
            GalleryDLContext.new(
                dataset=dataset,
                config=gallery_dl_config,
                repo=repo,
                event_loop=loop
            ) as gallery_dl_context
        ):
            async def _run_pass(pass_args: list[str]) -> int:
                pass_exit_code = 0
                gallery_dl_context.exception = loop.create_future()

                def _finish_future(exc: BaseException | None = None) -> None:
                    if not gallery_dl_context.exception.done():
                        if exc is not None:
                            gallery_dl_context.exception.set_exception(exc)
                        else:
                            gallery_dl_context.exception.set_result(None)

                # gallery-dl is synchronous, so we need to run it in a separate thread, and use the
                # thread-safe queue.Queue to communicate tasks back to the async loop.
                def gallery_dl_main():
                    nonlocal pass_exit_code
                    try:
                        sys.argv = pass_args
                        with (
                            contextlib.ExitStack() as stack,
                            with_gallery_dl_context(gallery_dl_context),
                        ):
                            if not gallery_dl_config.capture_output:
                                stack.enter_context(contextlib.redirect_stdout(DevNull()))

                            # Clear gallery_dl's internal state to avoid interference between runs.
                            gallery_dl.config.clear()

                            # gallery-dl sets the root logger in a pretty hacky way, adding an extra handler without modifying existing ones.
                            # To get normal behavior, we need to manually clear the root logger's handlers before running gallery-dl,
                            # and reset the logger afterward.
                            logging.getLogger().handlers.clear()
                            try:
                                pass_exit_code = gallery_dl.main() or 0
                            finally:
                                logging.basicConfig(level=config.log_level.upper(), force=True)
                                PathFormat.open = original_path_format_open

                        loop.call_soon_threadsafe(_finish_future, None)
                    except BaseException as exc:
                        loop.call_soon_threadsafe(_finish_future, exc)

                loop.run_in_executor(None, gallery_dl_main)
                await gallery_dl_context.exception
                return pass_exit_code

            exit_code = await _run_pass(base_args + list(args))
            while (follow_up := gallery_dl_context.pop_follow_up_urls()):
                exit_code |= await _run_pass(base_args + follow_up)

            return GalleryDLOutput(
                submission_files_processed=gallery_dl_context.submission_files_processed,
                submission_metadata_files_processed=gallery_dl_context.submission_metadata_files_processed,
                post_metadata_files_processed=gallery_dl_context.post_metadata_files_processed,
                exit_code=exit_code,
            )
    finally:
        sys.argv = old_argv
        PathFormat.open = original_path_format_open