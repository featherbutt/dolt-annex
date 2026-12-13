#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
A gallery-dl postprocessor for testing that sources are correctly formatting metadata for dolt-annex.
"""

import json

import gallery_dl

from dolt_annex.datatypes.errors import DoltAnnexApplicationError
from dolt_annex.gallery_dl_plugin.postprocessors import serialize_metadata
from dolt_annex.gallery_dl_plugin.sources.source_test import _gallery_dl_test_context

from .sources import get_source


def gallery_dl_post_test(metadata: dict):
    context = _gallery_dl_test_context.get()
    category = metadata["category"]
    subcategory = metadata["subcategory"]

    try:
        source = get_source(category, subcategory)
        serialized = serialize_metadata(metadata, source)
    except DoltAnnexApplicationError as e:
        context.error = e
        raise gallery_dl.exception.TerminateExtraction()

    post_id = str(metadata["_id"])
    context.seen_posts.append((subcategory, post_id))

    if post_id == context.target_post_id:
        context.post_metadata = json.loads(serialized.decode("utf-8"))
        context.subcategory = subcategory
        raise gallery_dl.exception.TerminateExtraction()

    if len(context.seen_posts) >= context.max_posts:
        context.hit_max_posts = True
        raise gallery_dl.exception.TerminateExtraction()