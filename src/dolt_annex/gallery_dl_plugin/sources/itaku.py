#!/usr/bin/env python
# -*- coding: utf-8 -*-

import copy
from typing import Optional
import gallery_dl.extractor.itaku
from typing_extensions import Any, Iterable, override

from .base import FileMetadata, GalleryDLSource, PathSelector, PostMetadata, mutate_remove_fields


class Itaku(
    GalleryDLSource,
    source_name="itaku.ee",
    extractor=gallery_dl.extractor.itaku.ItakuExtractor,
):
    """Support for itaku.ee"""

    @override
    def supported_subcategories(self) -> list[str]:
        return ["post", "posts", "image", "gallery"]

    @override
    def source_name_for_metadata(self, metadata: dict[str, Any]) -> str:
        subcategory = metadata.get("subcategory")
        if subcategory in ("post", "posts"):
            return "itaku.ee/posts"
        if subcategory in ("image", "gallery"):
            return "itaku.ee/images"
        if "image" in metadata or "sections" in metadata:
            return "itaku.ee/images"
        return "itaku.ee/posts"

    @override
    def fields_to_remove(self) -> PathSelector:
        return [
            "liked_by_you",
            "num_likes",
            "hotness_score",
            "too_mature",
            "blacklisted",
            "bookmarked_by_you",
            "num_reshares",
            "num_comments",
            "is_thumbnail_for_video",
            "show_content_warning",
            "reshared_by_you",
            # Some endpoints only return regular and xl images. Removing large makes the output consistent.
            "image_lg",
            "num_too_mature_imgs",
            ("folders", "num_posts"),
        ]

    @override
    def defer_post_metadata(self, metadata: PostMetadata) -> bool:
        return metadata.get("subcategory") in ("post", "posts")

    @override
    def collect_file_metadata(self, post_metadata: PostMetadata, file_metadata: FileMetadata) -> None:
        if (file_info := file_metadata.get("file")) is not None:
            file_copy = copy.deepcopy(file_info)
            mutate_remove_fields(file_copy, self.fields_to_remove())
            post_metadata.setdefault("gallery_images", []).append(file_copy)

    @override
    def follow_up_urls(self, metadata: PostMetadata) -> Iterable[str]:
        if self.source_name_for_metadata(metadata) != "itaku.ee/posts":
            return
        for image in metadata.get("gallery_images") or ():
            if (image_id := image.get("id")) is not None:
                yield f"https://itaku.ee/images/{image_id}"

    @override
    def download_url_for_metadata(self, metadata: FileMetadata) -> Optional[str]:
        if self.source_name_for_metadata(metadata) == "itaku.ee/images":
            if (video := metadata.get("video")) and isinstance(video, dict) and video.get("video"):
                return video["video"]
            return metadata.get("image")
        file_info = metadata.get("file")
        if isinstance(file_info, dict):
            return file_info.get("image")
        return None

    @override
    def format_post_metadata(self, metadata: PostMetadata):
        super().format_post_metadata(metadata)
        if (gallery_images := metadata.get("gallery_images")):
            for image in gallery_images:
                mutate_remove_fields(image, self.fields_to_remove())

    @override
    def assume_same_file(self, left: dict[str, Any], right: dict[str, Any], page_number: int) -> bool:
        if self.source_name_for_metadata(left) == "itaku.ee/images":
            return (
                left.get("image") == right.get("image")
                and left.get("video") == right.get("video")
                and left.get("date_edited") == right.get("date_edited")
            )
        left_file = left.get("file")
        right_images = right.get("gallery_images")
        if left_file is None or not isinstance(right_images, list):
            return False
        index = page_number - 1
        if index < 0 or index >= len(right_images):
            return False
        right_file = right_images[index]
        return (
            left_file.get("image") == right_file.get("image")
            and left_file.get("date_edited") == right_file.get("date_edited")
        )
