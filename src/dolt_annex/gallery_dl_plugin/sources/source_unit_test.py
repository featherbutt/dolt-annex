#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
Offline unit tests for GalleryDLSource metadata normalization, key extraction,
deduplication helpers, and source_test diagnostic diffing.

These tests protect against changes introduced by gallery-dl updates and modifications
to our parsing code, but do not protect against changes to the external sources themselves.
The online tests in source_test.py cover the actual external sources.
"""

import copy
import json
from dataclasses import dataclass
from typing import Any

import pytest

from dolt_annex.file_keys.base import MD5HSe, Sha256E
from dolt_annex.gallery_dl_plugin.postprocessors import serialize_metadata
from dolt_annex.gallery_dl_plugin.sources import category_to_source
from dolt_annex.gallery_dl_plugin.sources.ao3 import AO3
from dolt_annex.gallery_dl_plugin.sources.base import FileMetadata, GalleryDLSource, PostMetadata
from dolt_annex.gallery_dl_plugin.sources.e621 import E621
from dolt_annex.gallery_dl_plugin.sources.furaffinity import Furaffinity
from dolt_annex.gallery_dl_plugin.sources.gelbooru import Gelbooru
from dolt_annex.gallery_dl_plugin.sources.inkbunny import Inkbunny
from dolt_annex.gallery_dl_plugin.sources.itaku import Itaku
from dolt_annex.gallery_dl_plugin.sources.source_test import format_file_key_diff, format_json_diff


@dataclass
class OfflineMetadataCase:
    category: str
    raw_metadata: dict[str, Any]
    expected_id: str
    expected_metadata: dict[str, Any]


OFFLINE_METADATA_CASES: list[OfflineMetadataCase] = [
    OfflineMetadataCase(
        category="e621",
        raw_metadata={
            "category": "e621",
            "subcategory": "tag",
            "_private": "ignore",
            "id": 3165771,
            "score": {"up": 42, "down": 0, "total": 42},
            "fav_count": 99,
            "comment_count": 3,
            "is_favorited": False,
            "flags": {"deleted": False},
            "search_tags": "incendax",
            "vote": 0,
            "updated_at": "2026-01-01T00:00:00Z",
            "change_seq": 123456,
            "verified": True,
            "tags": ["zebra", "alpha"],
            "file": {"md5": "e08ee9f696b0c992be729298d0d6a58b", "size": 4369998, "ext": "png"},
        },
        expected_id="3165771",
        expected_metadata={
            "category": "e621",
            "id": 3165771,
            "tags": ["alpha", "zebra"],
            "file": {"md5": "e08ee9f696b0c992be729298d0d6a58b", "size": 4369998, "ext": "png"},
        },
    ),
    OfflineMetadataCase(
        category="furaffinity",
        raw_metadata={
            "category": "furaffinity",
            "subcategory": "favorite",
            "_url": "https://d.furaffinity.net/art/example/123.png",
            "id": 42609833,
            "title": "Sample Art",
            "filename": "123_example",
            "tags": ["fox", "Keywords", "sketch"],
            "comments": 12,
            "favorites": 50,
            "views": 1000,
            "search": "bindingsin",
            "user": "viewer",
            "favorite_id": 99999,
        },
        expected_id="42609833",
        expected_metadata={
            "category": "furaffinity",
            "id": 42609833,
            "title": "Sample Art",
            "filename": "123_example",
            "tags": ["fox", "sketch"],
        },
    ),
    OfflineMetadataCase(
        category="inkbunny",
        raw_metadata={
            "category": "inkbunny",
            "subcategory": "search",
            "submission_id": "2859344",
            "title": "Sample IB",
            "file_url_full": "https://us.ib.metapix.net/files/full/123/test.png",
            "last_file_update_datetime": "2023-01-01 00:00:00",
            "comments_count": "5",
            "favorites_count": "20",
            "guest_block": "f",
            "hidden": "f",
            "views": "500",
            "watching": "f",
            "user_icon_file_name": "icon.jpg",
            "user_icon_url_large": "https://us.ib.metapix.net/icons/l.jpg",
            "user_icon_url_medium": "https://us.ib.metapix.net/icons/m.jpg",
            "user_icon_url_small": "https://us.ib.metapix.net/icons/s.jpg",
            "search": "md5",
            "last_file_update_datetime_usertime": "2023-01-01 01:00:00",
            "create_datetime_usertime": "2023-01-01 01:00:00",
            "pools": [
                {
                    "pool_id": "10",
                    "name": "My Pool",
                    "count": "9",
                    "submission_left_submission_id": "111",
                    "submission_right_thumbnail_url_huge": "https://us.ib.metapix.net/thumb.jpg",
                }
            ],
        },
        expected_id="2859344",
        expected_metadata={
            "category": "inkbunny",
            "submission_id": "2859344",
            "title": "Sample IB",
            "file_url_full": "https://tx.ib.metapix.net/files/full/123/test.png",
            "last_file_update_datetime": "2023-01-01 00:00:00",
            "pools": [{"pool_id": "10", "name": "My Pool"}],
        },
    ),
    OfflineMetadataCase(
        category="pixiv",
        raw_metadata={
            "category": "pixiv",
            "subcategory": "search",
            "id": 204505,
            "title": "Sample Pixiv",
            "http": "200",
            "num": 1,
            "request": {},
            "total_view": 1000,
            "total_bookmarks": 200,
            "is_bookmarked": False,
            "is_muted": False,
            "seasonal_effect_animation_urls": None,
            "event_banners": [],
            "total_comments": 4,
            "comment_access_control": 0,
            "profile": {},
            "profile_publicity": {},
            "workspace": {},
            "restriction_attributes": [],
            "search": "tag",
            "suffix": "_p0",
            "filename": "204505_p0",
            "user": {
                "id": 39130,
                "name": "Artist",
                "account": "artist_acct",
                "is_followed": False,
                "is_access_blocking_user": False,
                "profile_image_urls": {"medium": "https://i.pximg.net/user.jpg"},
            },
        },
        expected_id="204505",
        expected_metadata={
            "category": "pixiv",
            "id": 204505,
            "title": "Sample Pixiv",
            "user": {
                "id": 39130,
                "name": "Artist",
                "account": "artist_acct",
            },
        },
    ),
    OfflineMetadataCase(
        category="nhentai",
        raw_metadata={
            "category": "nhentai",
            "subcategory": "gallery",
            "_private": True,
            "gallery_id": 625661,
            "title": "Sample Gallery",
            "count": 1,
        },
        expected_id="625661",
        expected_metadata={
            "category": "nhentai",
            "gallery_id": 625661,
            "title": "Sample Gallery",
            "count": 1,
        },
    ),
    OfflineMetadataCase(
        category="ao3",
        raw_metadata={
            "category": "ao3",
            "subcategory": "tag",
            "id": 1388040,
            "title": "Sample Work",
            "date": "2020-01-01",
            "bookmarks": 15,
            "comments": 7,
            "likes": 88,
            "views": 1200,
        },
        expected_id="1388040",
        expected_metadata={
            "category": "ao3",
            "id": 1388040,
            "title": "Sample Work",
            "date": "2020-01-01",
        },
    ),
    OfflineMetadataCase(
        category="gelbooru",
        raw_metadata={
            "category": "gelbooru",
            "subcategory": "tag",
            "id": 987654,
            "md5": "0123456789abcdef0123456789abcdef",
            "file_url": "https://img.gelbooru.com/images/01/23/0123456789abcdef0123456789abcdef.png",
            "tags": "1girl solo blue_eyes",
            "score": 10,
            "search_tags": "1girl",
            "has_comments": "true",
            "has_notes": "false",
        },
        expected_id="987654",
        expected_metadata={
            "category": "gelbooru",
            "id": 987654,
            "md5": "0123456789abcdef0123456789abcdef",
            "file_url": "https://img.gelbooru.com/images/01/23/0123456789abcdef0123456789abcdef.png",
            "tags": ["1girl", "solo", "blue_eyes"],
        },
    ),
    OfflineMetadataCase(
        category="itaku",
        raw_metadata={
            "category": "itaku",
            "subcategory": "post",
            "id": 23762,
            "title": "Sample Post",
            "liked_by_you": False,
            "num_likes": 42,
            "hotness_score": 11538.0,
            "too_mature": False,
            "blacklisted": {"is_blacklisted": False},
            "bookmarked_by_you": False,
            "num_reshares": 3,
            "num_comments": 2,
            "is_thumbnail_for_video": False,
            "show_content_warning": False,
            "reshared_by_you": False,
            "image_lg": "https://itaku.ee/lg.jpg",
            "num_too_mature_imgs": 0,
            "folders": [{"id": 1, "title": "Sketches", "num_posts": 10}],
            "gallery_images": [
                {
                    "id": 111817,
                    "title": "Child Image",
                    "num_likes": 11,
                    "image_lg": "https://itaku.ee/child_lg.jpg",
                }
            ],
        },
        expected_id="23762",
        expected_metadata={
            "category": "itaku",
            "id": 23762,
            "title": "Sample Post",
            "folders": [{"id": 1, "title": "Sketches"}],
            "gallery_images": [
                {
                    "id": 111817,
                    "title": "Child Image",
                }
            ],
        },
    ),
    OfflineMetadataCase(
        category="subscribestar",
        raw_metadata={
            "category": "subscribestar",
            "subcategory": "user-adult",
            "_private": "secret",
            "post_id": 555123,
            "author_name": "creator",
            "title": "Subscriber Post",
        },
        expected_id="555123",
        expected_metadata={
            "category": "subscribestar",
            "post_id": 555123,
            "author_name": "creator",
            "title": "Subscriber Post",
        },
    ),
]


def test_offline_cases_cover_all_registered_sources():
    """Ensure every source registered in category_to_source has an offline metadata unit test."""
    covered = {case.category for case in OFFLINE_METADATA_CASES}
    registered = set(category_to_source.keys())
    assert covered == registered, (
        f"Offline unit tests do not match registered sources. "
        f"Missing: {sorted(registered - covered)}, Extra: {sorted(covered - registered)}"
    )


@pytest.mark.parametrize("case", OFFLINE_METADATA_CASES, ids=[c.category for c in OFFLINE_METADATA_CASES])
def test_serialize_metadata_normalizes_source(case: OfflineMetadataCase):
    source: GalleryDLSource = category_to_source[case.category]
    metadata = PostMetadata(copy.deepcopy(case.raw_metadata))

    serialized = serialize_metadata(metadata, source)
    assert metadata["_id"] == case.expected_id

    parsed = json.loads(serialized.decode("utf-8"))
    if parsed != case.expected_metadata:
        pytest.fail(
            f"Normalized metadata mismatch for {case.category}:\n"
            f"{format_json_diff(case.expected_metadata, parsed)}"
        )


def test_e621_legacy_dict_tags_and_keys():
    source = E621()
    legacy = PostMetadata({
        "category": "e621",
        "subcategory": "post",
        "id": 14,
        "tags": {
            "artist": ["b_artist"],
            "character": [],
            "contributor": [],
            "copyright": [],
            "general": ["z_tag", "a_tag"],
            "invalid": [],
            "lore": [],
            "meta": [],
            "species": ["fox"],
        },
        "file": {"md5": "e08ee9f696b0c992be729298d0d6a58b", "size": 4369998, "ext": "png"},
    })
    parsed = json.loads(serialize_metadata(legacy, source).decode("utf-8"))
    assert parsed["tags"] == ["a_tag", "b_artist", "fox", "z_tag"]
    assert parsed["tags_artist"] == ["b_artist"]
    assert parsed["tags_general"] == ["z_tag", "a_tag"]

    keys = list(source.keys_from_metadata(FileMetadata(legacy)))
    assert keys == [MD5HSe(key=b"MD5_HSe-e08ee9f696b0c992be729298d0d6a58b--s4369998.png")]


def test_gelbooru_keys_and_pages():
    source = Gelbooru()
    meta = FileMetadata({"md5": "0123456789abcdef0123456789abcdef"})
    assert list(source.keys_from_metadata(meta)) == [b"MD5_HSe-0123456789abcdef0123456789abcdef"]
    assert source.num_pages(PostMetadata({})) == 1


def test_assume_same_file_helpers():
    fa = Furaffinity()
    assert fa.assume_same_file({"filename": "abc"}, {"filename": "abc"}, 1) is True
    assert fa.assume_same_file({"filename": "abc"}, {"filename": "def"}, 1) is False

    ib = Inkbunny()
    assert ib.assume_same_file(
        {"last_file_update_datetime": "2023-01-01"},
        {"last_file_update_datetime": "2023-01-01"},
        1,
    ) is True
    assert ib.assume_same_file(
        {"last_file_update_datetime": "2023-01-01"},
        {"last_file_update_datetime": "2024-01-01"},
        1,
    ) is False


def test_ao3_updated_dates():
    ao3 = AO3()
    assert ao3.updated_date({"date_completed": "2023", "date_updated": "2022", "date": "2021"}) == "2023"
    assert ao3.updated_date({"date_updated": "2022", "date": "2021"}) == "2022"
    assert ao3.updated_date({"date": "2021"}) == "2021"
    assert ao3.updated_date({}) == 0


def test_itaku_source_name_and_combined_post_metadata():
    source = Itaku()

    assert source.source_name_for_metadata({"subcategory": "post"}) == "itaku.ee/posts"
    assert source.source_name_for_metadata({"subcategory": "posts"}) == "itaku.ee/posts"
    assert source.source_name_for_metadata({"subcategory": "image"}) == "itaku.ee/images"
    assert source.source_name_for_metadata({"subcategory": "gallery"}) == "itaku.ee/images"
    # Fallback when reading already-serialized metadata without subcategory
    assert source.source_name_for_metadata({"id": 111817, "image": "https://itaku.ee/img.png"}) == "itaku.ee/images"
    assert source.source_name_for_metadata({"id": 23762, "num_images": 3, "content": "hi"}) == "itaku.ee/posts"

    assert source.defer_post_metadata(PostMetadata({"subcategory": "post"})) is True
    assert source.defer_post_metadata(PostMetadata({"subcategory": "posts"})) is True
    assert source.defer_post_metadata(PostMetadata({"subcategory": "image"})) is False
    assert source.defer_post_metadata(PostMetadata({"subcategory": "gallery"})) is False

    post_meta = PostMetadata({"category": "itaku", "subcategory": "post", "id": 23762})
    source.collect_file_metadata(
        post_meta,
        FileMetadata({
            "file": {
                "id": 111304,
                "title": "Img 1",
                "num_likes": 43,
                "image_lg": "https://itaku.ee/lg.jpg",
                "image": "https://itaku.ee/img1.png",
                "date_edited": "2022-06-30",
            }
        }),
    )
    assert post_meta["gallery_images"] == [
        {
            "id": 111304,
            "title": "Img 1",
            "image": "https://itaku.ee/img1.png",
            "date_edited": "2022-06-30",
        }
    ]

    assert source.assume_same_file(
        {"subcategory": "image", "image": "https://itaku.ee/a.png", "video": None, "date_edited": "2022"},
        {"image": "https://itaku.ee/a.png", "video": None, "date_edited": "2022"},
        1,
    ) is True
    assert source.assume_same_file(
        {"subcategory": "post", "file": {"image": "https://itaku.ee/img1.png", "date_edited": "2022-06-30"}},
        post_meta,
        1,
    ) is True
    assert source.assume_same_file(
        {"subcategory": "post", "file": {"image": "https://itaku.ee/img2.png", "date_edited": "2022-06-30"}},
        post_meta,
        1,
    ) is False

    assert list(source.follow_up_urls(post_meta)) == ["https://itaku.ee/images/111304"]
    assert list(source.follow_up_urls(PostMetadata({"subcategory": "image", "id": 111817}))) == []

    assert source.download_url_for_metadata(
        FileMetadata({"subcategory": "post", "file": {"image": "https://itaku.ee/img1.png"}})
    ) == "https://itaku.ee/img1.png"
    assert source.download_url_for_metadata(
        FileMetadata({"subcategory": "image", "image": "https://itaku.ee/img1.png", "video": None})
    ) == "https://itaku.ee/img1.png"
    assert source.download_url_for_metadata(
        FileMetadata({
            "subcategory": "image",
            "image": "https://itaku.ee/thumb.png",
            "video": {"video": "https://itaku.ee/clip.mp4"},
        })
    ) == "https://itaku.ee/clip.mp4"


def test_format_json_diff_reports_clear_paths():
    expected = {
        "id": 1,
        "removed_key": "old",
        "tags": ["a", "b"],
        "nested": {"count": 1, "keep": True},
    }
    actual = {
        "id": "1",
        "added_key": "new",
        "tags": ["a", "c"],
        "nested": {"count": 2, "keep": True},
    }
    diff = format_json_diff(expected, actual, "snapshot", "live")
    assert "+ added_key:" in diff
    assert "- removed_key:" in diff
    assert "~ id: type changed int -> str" in diff
    assert "~ tags: added ['c'], removed ['b']" in diff
    assert "~ nested.count: 1 -> 2" in diff


def test_format_file_key_diff_distinguishes_causes():
    md5_key = MD5HSe(key=b"MD5_HSe-e08ee9f696b0c992be729298d0d6a58b--s4369998.png")
    sha_key = Sha256E(key=b"SHA256E-s4369998--6e7e59d329d0aa2e3c33e48c7718e1557f46e943591a05a9521c7b52bb090020.png")
    type_diff = format_file_key_diff(md5_key, sha_key)
    assert "key type changed: MD5HSe -> Sha256E" in type_diff

    sha_key_webp = Sha256E(key=b"SHA256E-s100--0000000000000000000000000000000000000000000000000000000000000000.webp")
    field_diff = format_file_key_diff(sha_key, sha_key_webp)
    assert "extension changed: 'png' -> 'webp'" in field_diff
    assert "file size changed: 4369998 -> 100 bytes" in field_diff
    assert "sha256 hash changed:" in field_diff
