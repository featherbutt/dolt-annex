#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
A gallery-dl postprocessor for testing that sources are correctly formatting metadata for dolt-annex.
"""

import json

import gallery_dl

from dolt_annex.datatypes.errors import DoltAnnexApplicationError
from dolt_annex.gallery_dl_plugin.postprocessors import serialize_metadata, snapshot_post_metadata
from dolt_annex.gallery_dl_plugin.sources.base import FileMetadata, PostMetadata
from dolt_annex.gallery_dl_plugin.sources.source_test import _gallery_dl_test_context

from .sources import get_source


def _record_post_result(context, source, subcategory: str, metadata: dict) -> None:
    serialized = serialize_metadata(metadata, source)
    post_id = str(metadata["_id"])
    context.seen_posts.append((subcategory, post_id))

    if post_id == context.target_post_id:
        context.post_metadata = json.loads(serialized.decode("utf-8"))
        context.subcategory = subcategory
        raise gallery_dl.exception.TerminateExtraction()

    if len(context.seen_posts) >= context.max_posts:
        context.hit_max_posts = True
        raise gallery_dl.exception.TerminateExtraction()


def gallery_dl_post_test(metadata: dict):
    context = _gallery_dl_test_context.get()
    category = metadata["category"]
    subcategory = metadata["subcategory"]

    try:
        source = get_source(category, subcategory)
        source.format_post_metadata(metadata)
    except DoltAnnexApplicationError as e:
        context.error = e
        raise gallery_dl.exception.TerminateExtraction()

    if source.defer_post_metadata(PostMetadata(metadata)):
        context.pending_post = (source, subcategory, snapshot_post_metadata(PostMetadata(metadata)))
        return

    _record_post_result(context, source, subcategory, metadata)


def gallery_dl_prepare_test(metadata: dict):
    context = _gallery_dl_test_context.get()
    if context.pending_post is None:
        return
    source, _, pending_metadata = context.pending_post
    source.collect_file_metadata(pending_metadata, FileMetadata(metadata))


def gallery_dl_post_after_test(metadata: dict):
    context = _gallery_dl_test_context.get()
    if context.pending_post is None:
        return
    source, subcategory, pending_metadata = context.pending_post
    context.pending_post = None
    _record_post_result(context, source, subcategory, pending_metadata)
