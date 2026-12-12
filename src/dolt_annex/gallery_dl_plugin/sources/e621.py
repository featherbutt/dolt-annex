#!/usr/bin/env python
# -*- coding: utf-8 -*-

from typing import Iterable

from typing_extensions import Any, override

import gallery_dl.extractor.e621

from dolt_annex.file_keys.base import FileKey, FileKeyPrefix
from dolt_annex.file_keys.base import MD5HSe

from .base import GalleryDLSource, PathSelector, mutate_remove_fields

class E621(
    GalleryDLSource,
    source_name = "e621.net",
    extractor=gallery_dl.extractor.e621.E621Extractor,
    uses_login = True,
    uses_api_key = True,
):
    """Support for e621.net"""

    @override
    def supported_subcategories(self) -> list[str]:
        return ["post", "tag"]
    
    @override
    def fields_to_remove(self) -> PathSelector:
        return [
            "score",
            "fav_count",
            "comment_count",
            "is_favorited",
            "flags",
            "search_tags",
            "vote",
            "updated_at",
            "change_seq",
            "verified",
        ]

    @override
    def keys_from_metadata(self, metadata: dict[str, Any]) -> Iterable[FileKey | FileKeyPrefix]:
        file_info = metadata["file"]
        md5 = file_info["md5"]
        size = file_info["size"]
        ext = file_info["ext"]
        yield MD5HSe.from_fields(size=size, md5=md5, extension=ext)

    def format_post_metadata(self, metadata: dict[str, Any]):
        """
        gallery-dl changed how tags are formatted, to standardize tags across sources.
        In the event that posts were downloaded with an older version of gallery-dl,
        this normalizes the tags to the new format.
        """
        mutate_remove_fields(metadata, self.fields_to_remove())
        metadata["_id"] = self.id(metadata)
        old_tags = metadata["tags"]
        if isinstance(old_tags, dict):
            tag_types = ["artist", "character", "contributor", "copyright", "general", "invalid", "lore", "meta", "species"]
            all_tags = []
            for tag_type in tag_types:
                metadata[f"tags_{tag_type}"] = old_tags[tag_type]
                all_tags.extend(old_tags[tag_type])
            
            metadata["tags"] = all_tags
        metadata["tags"].sort()
            
    format_file_metadata = format_post_metadata