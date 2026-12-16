#!/usr/bin/env python
# -*- coding: utf-8 -*-

import contextlib
import contextvars
from dataclasses import dataclass, field
import difflib
import inspect
import io
import json
import logging
import pathlib
import sys
from typing import Any
from typing_extensions import Optional

import gallery_dl
import gallery_dl.extractor
import pytest

from dolt_annex.datatypes.async_utils import as_acm
from dolt_annex.file_keys import Sha256E
from dolt_annex.file_keys.base import FileKey, MD5HSe
from dolt_annex.gallery_dl_plugin import make_default_schema, run_gallery_dl
from dolt_annex.gallery_dl_plugin.sources import category_to_source
from dolt_annex.gallery_dl_plugin.sources.ao3 import AO3
from dolt_annex.gallery_dl_plugin.sources.base import GalleryDLSource
from dolt_annex.gallery_dl_plugin.sources.e621 import E621
from dolt_annex.gallery_dl_plugin.sources.furaffinity import Furaffinity
from dolt_annex.gallery_dl_plugin.sources.gelbooru import Gelbooru
from dolt_annex.gallery_dl_plugin.sources.inkbunny import Inkbunny
from dolt_annex.gallery_dl_plugin.sources.itaku import Itaku
from dolt_annex.gallery_dl_plugin.sources.nhentai import NHentai
from dolt_annex.gallery_dl_plugin.sources.pixiv import Pixiv
from dolt_annex.gallery_dl_plugin.sources.subscribestar import SubscribeStar
from dolt_annex.replicated_db.dolt import DatabaseConnection
from dolt_annex.util.test_util import EnvironmentForTest

# For each source, provide a sample URL for each supported subcategory.
# These tests ensure that gallery-dl can successfully download from each subcategory,
# and that the provided id is downloaded for each subcategory with identical metadata.

TESTDATA_DIR = pathlib.Path(__file__).parent / "testdata"
DEFAULT_MAX_POSTS = 50


@dataclass
class GalleryDLTestContext:
    target_post_id: str
    max_posts: int = DEFAULT_MAX_POSTS
    post_metadata: Optional[dict[str, Any]] = None
    subcategory: Optional[str] = None
    seen_posts: list[tuple[str, str]] = field(default_factory=list)
    hit_max_posts: bool = False
    error: Optional[Exception] = None
    pending_post: Optional[tuple[GalleryDLSource, str, Any]] = None


_gallery_dl_test_context = contextvars.ContextVar[GalleryDLTestContext]("gallery_dl_test_context")


@contextlib.contextmanager
def with_gallery_dl_test_context(context: GalleryDLTestContext):
    token = _gallery_dl_test_context.set(context)
    try:
        yield
    finally:
        _gallery_dl_test_context.reset(token)


@dataclass
class SourceUrl:
    subcategory: str
    url: str


@dataclass
class MetadataTest:
    """A test that a particular post can be downloaded from multiple URLs with identical metadata."""
    test_id: str
    post_url: SourceUrl
    urls: list[SourceUrl]


@dataclass
class TableRow:
    file_key: FileKey
    part: int


@dataclass
class ImportTest:
    """A test that a particular post can be imported into the database."""
    post_url: SourceUrl
    id: int
    rows: list[TableRow]
    metadata_snapshot: Optional[str] = None
    expected_source: Optional[str] = None
    follow_up_imports: list["ImportTest"] = field(default_factory=list)


@dataclass
class SourceTests:
    """All tests for a particular source."""
    metadata_tests: list[MetadataTest] = field(default_factory=list)
    import_tests: list[ImportTest] = field(default_factory=list)
    untested_subcategories: dict[str, str] = field(default_factory=dict)
    untested_import_reason: Optional[str] = None
    markers: list[pytest.MarkDecorator] = field(default_factory=list)


tests: dict[type[GalleryDLSource], SourceTests] = {
    Furaffinity: SourceTests(
        metadata_tests=[
            MetadataTest(
                test_id="42609833",
                post_url=SourceUrl("post", "https://www.furaffinity.net/view/42609833/"),
                urls=[
                    SourceUrl("search", "https://www.furaffinity.net/search/?q=%40keywords+bindingsin"),
                    SourceUrl("favorite", "https://www.furaffinity.net/favorites/tobiasfeatherbutt/"),
                ],
            ),
            MetadataTest(
                test_id="31302258",
                post_url=SourceUrl("post", "https://www.furaffinity.net/view/31302258/"),
                urls=[
                    SourceUrl("gallery", "https://www.furaffinity.net/gallery/entvanen/"),
                    SourceUrl("gallery", "https://www.furaffinity.net/user/entvanen/"),
                ],
            ),
        ],
        untested_import_reason="Blocked by Cloudflare in CI; no golden import snapshot recorded yet",
        markers=[pytest.mark.cloudflare],
    ),
    Pixiv: SourceTests(
        metadata_tests=[
            MetadataTest(
                test_id="204505",
                post_url=SourceUrl("work", "https://www.pixiv.net/en/artworks/204505"),
                urls=[
                    SourceUrl("search", "https://www.pixiv.net/en/tags/%E7%9F%B3%E6%AE%B5/artworks?order=date"),
                ],
            ),
            MetadataTest(
                test_id="24254334",
                post_url=SourceUrl("work", "https://www.pixiv.net/en/artworks/24254334"),
                urls=[
                    SourceUrl("artworks", "https://www.pixiv.net/en/users/39130"),
                ],
            ),
        ],
        import_tests=[
            ImportTest(
                post_url=SourceUrl("work", "https://www.pixiv.net/en/artworks/204505"),
                id=204505,
                rows=[TableRow(
                    file_key=Sha256E(key=b"SHA256E-s413096--6e7e59d329d0aa2e3c33e48c7718e1557f46e943591a05a9521c7b52bb090020.jpg"),
                    part=1,
                )],
            ),
        ],
        untested_subcategories={
            "user": "Dispatches to artworks subcategory; exercised via https://www.pixiv.net/en/users/39130",
        },
        markers=[pytest.mark.auth],
    ),
    Inkbunny: SourceTests(
        metadata_tests=[
            MetadataTest(
                test_id="2859344",
                post_url=SourceUrl("post", "https://inkbunny.net/s/2859344"),
                urls=[
                    SourceUrl("user", "https://inkbunny.net/bindingsin/"),
                    SourceUrl("search", "https://inkbunny.net/submissionsviewall.php?mode=search&page=1&orderby=&text=0c3af53e7b6bee504f853914d70ec0cc&md5=yes"),
                ],
            ),
        ],
        import_tests=[
            ImportTest(
                post_url=SourceUrl("post", "https://inkbunny.net/s/3822970"),
                id=3822970,
                rows=[
                    TableRow(
                        file_key=Sha256E(key=b"SHA256E-s1166228--397140a1e36cd2392e40f4896fc99e7e31c923057168ae78661c7257ea42c869.gif"),
                        part=1,
                    ),
                    TableRow(
                        file_key=Sha256E(key=b"SHA256E-s1234946--fdebc1b6085f51d2f15b9254e8be12344423e98cbf08c9957682d361067d475b.gif"),
                        part=2,
                    ),
                ],
            ),
        ],
        untested_subcategories={
            "unread": "Requires an authenticated account's unread submissions feed",
        },
    ),
    NHentai: SourceTests(
        metadata_tests=[
            MetadataTest(
                test_id="454571",
                post_url=SourceUrl("gallery", "https://nhentai.net/g/454571/"),
                urls=[
                    SourceUrl("gallery", "https://nhentai.net/tag/aira-shiratori/"),
                    SourceUrl("gallery", "https://nhentai.net/search/?q=invincible+onigiri"),
                ],
            ),
        ],
        import_tests=[
            ImportTest(
                post_url=SourceUrl("gallery", "https://nhentai.net/g/625661/"),
                id=625661,
                rows=[TableRow(
                    file_key=Sha256E(key=b"SHA256E-s71612--67f7f28a088200063e4bd41773595ae02d692c4ea9934ea46aa1cb79972b524a.webp"),
                    part=1,
                )],
            ),
        ],
    ),
    E621: SourceTests(
        metadata_tests=[
            MetadataTest(
                test_id="14",
                post_url=SourceUrl("post", "https://e621.net/posts/14"),
                urls=[
                    SourceUrl("tag", "https://e621.net/posts?tags=incendax+order%3Aid"),
                ],
            ),
        ],
        import_tests=[
            ImportTest(
                post_url=SourceUrl("post", "https://e621.net/posts/3165771"),
                id=3165771,
                rows=[TableRow(
                    file_key=MD5HSe(key=b"MD5_HSe-e08ee9f696b0c992be729298d0d6a58b--s4369998.png"),
                    part=1,
                )],
            ),
        ],
    ),
    Itaku: SourceTests(
        metadata_tests=[
            MetadataTest(
                test_id="111817",
                post_url=SourceUrl("image", "https://itaku.ee/images/111817"),
                urls=[
                    SourceUrl("gallery", "https://itaku.ee/profile/piku/gallery"),
                ],
            ),
            MetadataTest(
                test_id="23762",
                post_url=SourceUrl("post", "https://itaku.ee/posts/23762"),
                urls=[
                    SourceUrl("posts", "https://itaku.ee/profile/piku/posts"),
                ],
            ),
        ],
        import_tests=[
            ImportTest(
                post_url=SourceUrl("image", "https://itaku.ee/images/111817"),
                id=111817,
                expected_source="itaku.ee/images",
                rows=[TableRow(
                    file_key=Sha256E(key=b"SHA256E-s389518--a49270c0268a9551023e6596e5d55573bb8b38b1a24da105951cfd8b23b99258.png"),
                    part=1,
                )],
            ),
            ImportTest(
                post_url=SourceUrl("post", "https://itaku.ee/posts/23762"),
                id=23762,
                expected_source="itaku.ee/posts",
                rows=[
                    TableRow(
                        file_key=Sha256E(key=b"SHA256E-s1128554--bdc4fcc7a8057e2f3825996b7a0231cd8734715db96d7f6f154160274841e91d.png"),
                        part=1,
                    ),
                    TableRow(
                        file_key=Sha256E(key=b"SHA256E-s1931458--6f88a27692ac734f3df3115bbac1238efac455ddcd6c72829a8ea025d5cd03d7.png"),
                        part=2,
                    ),
                    TableRow(
                        file_key=Sha256E(key=b"SHA256E-s832890--4109a92e8f8a15dceff2a8480373f199dffef38cd0b6729bbe0eade74e450a9e.png"),
                        part=3,
                    ),
                ],
                follow_up_imports=[
                    ImportTest(
                        post_url=SourceUrl("image", "https://itaku.ee/images/111304"),
                        id=111304,
                        expected_source="itaku.ee/images",
                        rows=[TableRow(
                            file_key=Sha256E(key=b"SHA256E-s1128554--bdc4fcc7a8057e2f3825996b7a0231cd8734715db96d7f6f154160274841e91d.png"),
                            part=1,
                        )],
                    ),
                    ImportTest(
                        post_url=SourceUrl("image", "https://itaku.ee/images/111303"),
                        id=111303,
                        expected_source="itaku.ee/images",
                        rows=[TableRow(
                            file_key=Sha256E(key=b"SHA256E-s1931458--6f88a27692ac734f3df3115bbac1238efac455ddcd6c72829a8ea025d5cd03d7.png"),
                            part=1,
                        )],
                    ),
                    ImportTest(
                        post_url=SourceUrl("image", "https://itaku.ee/images/111302"),
                        id=111302,
                        expected_source="itaku.ee/images",
                        rows=[TableRow(
                            file_key=Sha256E(key=b"SHA256E-s832890--4109a92e8f8a15dceff2a8480373f199dffef38cd0b6729bbe0eade74e450a9e.png"),
                            part=1,
                        )],
                    ),
                ],
            ),
        ],
    ),
    AO3: SourceTests(
        metadata_tests=[
            MetadataTest(
                test_id="1388040",
                post_url=SourceUrl("work", "https://archiveofourown.org/works/1388040"),
                urls=[
                    SourceUrl("tag", "https://archiveofourown.org/tags/Original%20Work/works"),
                    SourceUrl("search", "https://archiveofourown.org/works/search?work_search%5Bquery%5D=1388040"),
                ],
            ),
        ],
        untested_import_reason="AO3 aggressively rate-limits unauthenticated requests (429 / timeouts); no golden snapshot recorded yet",
        markers=[pytest.mark.rate_limited],
    ),
    Gelbooru: SourceTests(
        untested_subcategories={
            "tag": "Gelbooru API requires api-key and user-id authentication; only tag subcategory is supported",
        },
        untested_import_reason="Gelbooru API requires api-key and user-id authentication",
        markers=[pytest.mark.auth],
    ),
    SubscribeStar: SourceTests(
        untested_subcategories={
            "user-adult": "Requires subscriber login/cookies",
        },
        untested_import_reason="Requires subscriber login/cookies",
        markers=[pytest.mark.auth],
    ),
}

# Dynamic subcategories constructed at runtime by gallery-dl extractors (verified via extractor.find)
DYNAMIC_SUBCATEGORY_PROBES: dict[tuple[str, str], str] = {
    ("subscribestar", "user-adult"): "https://subscribestar.adult/example",
}


def _preview(value: Any, max_len: int = 160) -> str:
    text = json.dumps(value, ensure_ascii=False, sort_keys=True)
    if len(text) > max_len:
        return text[: max_len - 3] + "..."
    return text


def _collect_json_diffs(expected: Any, actual: Any, path: str, diffs: list[str]) -> None:
    if type(expected) is not type(actual):
        diffs.append(
            f"~ {path}: type changed {type(expected).__name__} -> {type(actual).__name__} "
            f"({_preview(expected)} -> {_preview(actual)})"
        )
        return

    if isinstance(expected, dict):
        expected_keys = set(expected.keys())
        actual_keys = set(actual.keys())
        for key in sorted(actual_keys - expected_keys):
            child = f"{path}.{key}" if path else key
            diffs.append(f"+ {child}: {_preview(actual[key])}")
        for key in sorted(expected_keys - actual_keys):
            child = f"{path}.{key}" if path else key
            diffs.append(f"- {child}: {_preview(expected[key])}")
        for key in sorted(expected_keys & actual_keys):
            child = f"{path}.{key}" if path else key
            _collect_json_diffs(expected[key], actual[key], child, diffs)
        return

    if isinstance(expected, list):
        if expected == actual:
            return
        if all(isinstance(x, str) for x in expected) and all(isinstance(x, str) for x in actual):
            expected_set = set(expected)
            actual_set = set(actual)
            added = sorted(actual_set - expected_set)
            removed = sorted(expected_set - actual_set)
            if added or removed:
                parts = []
                if added:
                    parts.append(f"added {added}")
                if removed:
                    parts.append(f"removed {removed}")
                diffs.append(f"~ {path}: {', '.join(parts)}")
            else:
                diffs.append(f"~ {path}: list order/duplicates changed ({_preview(expected)} -> {_preview(actual)})")
            return

        min_len = min(len(expected), len(actual))
        for i in range(min_len):
            _collect_json_diffs(expected[i], actual[i], f"{path}[{i}]", diffs)
        if len(actual) > min_len:
            for i in range(min_len, len(actual)):
                diffs.append(f"+ {path}[{i}]: {_preview(actual[i])}")
        elif len(expected) > min_len:
            for i in range(min_len, len(expected)):
                diffs.append(f"- {path}[{i}]: {_preview(expected[i])}")
        return

    if expected != actual:
        diffs.append(f"~ {path}: {_preview(expected)} -> {_preview(actual)}")


def format_json_diff(
    expected: Any,
    actual: Any,
    expected_label: str = "expected",
    actual_label: str = "actual",
) -> str:
    diffs: list[str] = []
    _collect_json_diffs(expected, actual, "", diffs)
    header = f"Differences ({expected_label} -> {actual_label}):"
    if not diffs:
        return f"{header}\n  (no structural JSON differences; check raw formatting/encoding)"
    return header + "\n" + "\n".join(f"  {line}" for line in diffs)


def format_file_key_diff(expected: FileKey, actual: FileKey) -> str:
    lines = [
        f"expected: {expected}",
        f"actual:   {actual}",
    ]
    if type(expected) is not type(actual):
        lines.append(
            f"key type changed: {type(expected).__name__} -> {type(actual).__name__} "
            "(check keys_from_metadata / key selection)"
        )
    else:
        exp_fields = expected.to_fields()
        act_fields = actual.to_fields()
        if exp_fields.get("extension") != act_fields.get("extension"):
            lines.append(f"extension changed: {exp_fields.get('extension')!r} -> {act_fields.get('extension')!r}")
        if exp_fields.get("size") != act_fields.get("size"):
            lines.append(f"file size changed: {exp_fields.get('size')} -> {act_fields.get('size')} bytes")
        if expected.hash() != actual.hash():
            lines.append(f"{expected.hash_name} hash changed: {expected.hash()} -> {actual.hash()}")
    return "\n".join(lines)


def snapshot_path_for(site: type[GalleryDLSource], test: ImportTest) -> pathlib.Path:
    source_dir = test.expected_source or site.source_name
    rel = test.metadata_snapshot or f"{source_dir}/{test.id}.json"
    return TESTDATA_DIR / "metadata" / rel


def get_metadata(
    url: str,
    test_id: str,
    subcategory: Optional[str] = None,
    max_posts: int = DEFAULT_MAX_POSTS,
    auth_config_path: Optional[pathlib.Path] = None,
) -> dict[str, Any]:
    plugin_dir = pathlib.Path(__file__).parent.parent
    base_config_path = plugin_dir / "gallery_dl_config.json"
    test_config_path = plugin_dir / "gallery_dl_test_config.json"

    # --ignore-config prevents user-global ~/.config/gallery-dl/config.json from leaking into tests.
    # -N file:id skips downloading media files since we only care about post metadata.
    new_argv = [
        "gallery-dl",
        "--ignore-config",
        "--warning",
        "-N",
        "file:id",
        "--config",
        str(base_config_path),
        "--config",
        str(test_config_path),
    ]
    if auth_config_path is not None:
        new_argv += ["--config", str(auth_config_path)]
    new_argv.append(url)

    gallery_dl_test_context = GalleryDLTestContext(target_post_id=test_id, max_posts=max_posts)
    stderr_buf = io.StringIO()
    old_argv = sys.argv
    root_logger = logging.getLogger()
    old_handlers = list(root_logger.handlers)
    old_level = root_logger.level
    exit_code = 0

    try:
        sys.argv = new_argv
        root_logger.handlers.clear()
        with (
            with_gallery_dl_test_context(gallery_dl_test_context),
            contextlib.redirect_stderr(stderr_buf),
        ):
            # Clear gallery_dl's internal state to avoid interference between tests.
            gallery_dl.config.clear()
            exit_code = gallery_dl.main() or 0
    finally:
        sys.argv = old_argv
        root_logger.handlers = old_handlers
        root_logger.setLevel(old_level)

    captured_logs = stderr_buf.getvalue().strip()

    if gallery_dl_test_context.error is not None:
        raise gallery_dl_test_context.error

    if gallery_dl_test_context.post_metadata is not None:
        if subcategory is not None:
            assert gallery_dl_test_context.subcategory == subcategory, (
                f"Expected to parse {url} as '{subcategory}' subcategory, "
                f"but found '{gallery_dl_test_context.subcategory}'"
            )
        return gallery_dl_test_context.post_metadata

    seen = gallery_dl_test_context.seen_posts
    sample_seen = ", ".join(f"{sub}:{pid}" for sub, pid in seen[:10])
    if len(seen) > 10:
        sample_seen += f", ... ({len(seen)} total)"
    diag_lines = [
        f"Test post with id '{test_id}' not found when fetching {url}",
        f"gallery-dl exit code: {exit_code}",
        f"posts seen: {len(seen)}"
        + (f" (stopped at max_posts={max_posts})" if gallery_dl_test_context.hit_max_posts else ""),
    ]
    if sample_seen:
        diag_lines.append(f"seen posts (subcategory:id): {sample_seen}")
    if captured_logs:
        diag_lines.append(f"gallery-dl stderr:\n{captured_logs}")
    pytest.fail("\n".join(diag_lines))


_post_metadata_cache: dict[tuple[str, str, str], dict[str, Any]] = {}


def _metadata_test_params():
    params = []
    for site, source_tests in tests.items():
        for metadata_test in source_tests.metadata_tests:
            subcat_counts: dict[str, int] = {}
            for url in metadata_test.urls:
                count = subcat_counts.get(url.subcategory, 0) + 1
                subcat_counts[url.subcategory] = count
                suffix = f"{url.subcategory}-{count}" if count > 1 else url.subcategory
                param_id = f"{site.source_name}-{metadata_test.test_id}-{suffix}"
                params.append(
                    pytest.param(
                        site,
                        metadata_test,
                        url,
                        id=param_id,
                        marks=[pytest.mark.xdist_group(site.source_name), *source_tests.markers],
                    )
                )
    return params


def _import_test_params():
    params = []
    for site, source_tests in tests.items():
        for import_test in source_tests.import_tests:
            param_id = f"{site.source_name}-{import_test.id}"
            params.append(
                pytest.param(
                    site,
                    import_test,
                    id=param_id,
                    marks=[pytest.mark.xdist_group(site.source_name), *source_tests.markers],
                )
            )
    return params


@pytest.mark.live
@pytest.mark.parametrize(("site", "metadata_test", "url"), _metadata_test_params())
def test_source_metadata(
    temp_dir: pathlib.Path,
    gallery_dl_auth_config: Optional[pathlib.Path],
    site: type[GalleryDLSource],
    metadata_test: MetadataTest,
    url: SourceUrl,
):
    """Test that we can download metadata for a post from multiple subcategories with identical results."""
    cache_key = (site.source_name, metadata_test.test_id, metadata_test.post_url.url)
    if cache_key not in _post_metadata_cache:
        _post_metadata_cache[cache_key] = get_metadata(
            metadata_test.post_url.url,
            metadata_test.test_id,
            metadata_test.post_url.subcategory,
            auth_config_path=gallery_dl_auth_config,
        )
    post = _post_metadata_cache[cache_key]

    subcategory_post = get_metadata(
        url.url,
        metadata_test.test_id,
        url.subcategory,
        auth_config_path=gallery_dl_auth_config,
    )
    if subcategory_post != post:
        diff = format_json_diff(
            post,
            subcategory_post,
            expected_label=f"{metadata_test.post_url.subcategory} ({metadata_test.post_url.url})",
            actual_label=f"{url.subcategory} ({url.url})",
        )
        pytest.fail(
            f"Metadata mismatch for {site.source_name} post {metadata_test.test_id} "
            f"between {metadata_test.post_url.subcategory!r} and {url.subcategory!r}:\n{diff}"
        )


@pytest.mark.live
@pytest.mark.asyncio
@pytest.mark.parametrize(("site", "import_test"), _import_test_params())
async def test_source_database(
    setup: EnvironmentForTest,
    update_snapshots: bool,
    gallery_dl_auth_config: Optional[pathlib.Path],
    site: type[GalleryDLSource],
    import_test: ImportTest,
):
    """Test that we can import a post and that its files and metadata match expectations."""
    dataset_schema = make_default_schema("gallery-dl")
    stderr_buf = io.StringIO()
    extra_configs = (gallery_dl_auth_config,) if gallery_dl_auth_config is not None else ()

    async with (
        DatabaseConnection.open(setup.config) as conn,
        as_acm(conn.open_dataset(dataset_schema)) as dataset,
        dataset.with_repo(setup.local_repo) as local_dataset,
    ):
        with contextlib.redirect_stderr(stderr_buf):
            output = await run_gallery_dl(
                setup.config,
                setup.local_repo,
                dataset,
                import_test.post_url.url,
                ignore_default_config=True,
                extra_config_paths=extra_configs,
            )

        captured_logs = stderr_buf.getvalue().strip()
        log_suffix = f"\ngallery-dl stderr:\n{captured_logs}" if captured_logs else ""

        expected_imports = [import_test, *import_test.follow_up_imports]
        expected_total_submission_rows = sum(len(imp.rows) for imp in expected_imports)

        assert output.exit_code == 0, (
            f"gallery-dl exited with status {output.exit_code} for {import_test.post_url.url}{log_suffix}"
        )
        assert output.submission_files_processed == len(import_test.rows), (
            f"Expected to process {len(import_test.rows)} submission files for {import_test.post_url.url}, "
            f"but processed {output.submission_files_processed}{log_suffix}"
        )
        assert output.post_metadata_files_processed == len(expected_imports), (
            f"Expected to process {len(expected_imports)} post metadata file(s) for {import_test.post_url.url}, "
            f"but processed {output.post_metadata_files_processed}{log_suffix}"
        )

        await conn.flush()
        submission_rows = list(local_dataset.get_table("submissions").get_rows())
        metadata_rows = list(local_dataset.get_table("metadata").get_rows())

        assert len(submission_rows) == expected_total_submission_rows, (
            f"Expected {expected_total_submission_rows} submission rows, got {len(submission_rows)}: {submission_rows}"
        )
        assert len(metadata_rows) == len(expected_imports), (
            f"Expected {len(expected_imports)} metadata row(s), got {len(metadata_rows)}: {metadata_rows}"
        )

        metadata_by_key = {(row["source"], row["id"]): row for row in metadata_rows}
        submissions_by_key: dict[tuple[str, int], list[dict[str, Any]]] = {}
        for row in submission_rows:
            submissions_by_key.setdefault((row["source"], row["id"]), []).append(row)

        for expected_import in expected_imports:
            expected_source = expected_import.expected_source or site.source_name
            record_key = (expected_source, expected_import.id)
            assert record_key in metadata_by_key, (
                f"Expected metadata row for {record_key}, found {sorted(metadata_by_key.keys())}"
            )
            metadata_row = metadata_by_key[record_key]
            actual_metadata_key = FileKey.must_parse(metadata_row["file_key"])
            actual_metadata_bytes = await setup.local_repo.file_store.get_file_bytes(actual_metadata_key)

            snapshot_path = snapshot_path_for(site, expected_import)
            if update_snapshots:
                snapshot_path.parent.mkdir(parents=True, exist_ok=True)
                snapshot_path.write_bytes(actual_metadata_bytes)

            if not snapshot_path.exists():
                pytest.fail(
                    f"Missing metadata snapshot: {snapshot_path}\n"
                    f"Actual file key: {actual_metadata_key}\n"
                    "Run pytest with --update-snapshots to create it."
                )

            expected_metadata_bytes = snapshot_path.read_bytes()
            expected_metadata_key = Sha256E.from_bytes(expected_metadata_bytes, extension="json")

            if actual_metadata_key != expected_metadata_key:
                expected_json = json.loads(expected_metadata_bytes.decode("utf-8"))
                actual_json = json.loads(actual_metadata_bytes.decode("utf-8"))
                diff = format_json_diff(
                    expected_json,
                    actual_json,
                    expected_label=f"snapshot {snapshot_path.name}",
                    actual_label="live download",
                )
                if expected_json == actual_json:
                    text_diff = "".join(
                        difflib.unified_diff(
                            expected_metadata_bytes.decode("utf-8").splitlines(keepends=True),
                            actual_metadata_bytes.decode("utf-8").splitlines(keepends=True),
                            fromfile=str(snapshot_path),
                            tofile="actual",
                        )
                    )
                    diff = f"{diff}\n{text_diff}"
                pytest.fail(
                    f"Metadata snapshot mismatch for {expected_source} post {expected_import.id} "
                    f"({expected_import.post_url.url})\n"
                    f"snapshot: {snapshot_path}\n"
                    f"expected key: {expected_metadata_key}\n"
                    f"actual key:   {actual_metadata_key}\n"
                    f"{diff}\n"
                    "(If this upstream change is expected, re-run with --update-snapshots)"
                )

            actual_sub_rows = sorted(
                submissions_by_key.get(record_key, []),
                key=lambda row: int(row["part"]),
            )
            assert len(actual_sub_rows) == len(expected_import.rows), (
                f"Expected {len(expected_import.rows)} submission rows for {record_key}, "
                f"got {len(actual_sub_rows)}: {actual_sub_rows}"
            )
            for expected_row, actual_row in zip(expected_import.rows, actual_sub_rows):
                actual_file_key = FileKey.must_parse(actual_row["submission_file_key"])
                actual_source: str = actual_row["source"]
                actual_id: int = actual_row["id"]
                actual_row_metadata_key = FileKey.must_parse(actual_row["metadata_file_key"])
                actual_part: int = actual_row["part"]

                assert actual_source == expected_source
                assert actual_id == expected_import.id
                assert actual_part == expected_row.part
                assert actual_row_metadata_key == expected_metadata_key, (
                    f"Submission row part {actual_part} metadata_file_key {actual_row_metadata_key} "
                    f"does not match metadata table key {expected_metadata_key}"
                )
                if actual_file_key != expected_row.file_key:
                    pytest.fail(
                        f"Submission file key mismatch for {expected_source} post {expected_import.id} part {actual_part}:\n"
                        f"{format_file_key_diff(expected_row.file_key, actual_file_key)}"
                    )


@pytest.mark.live
@pytest.mark.asyncio
async def test_hash_in_metadata(setup: EnvironmentForTest):
    """
    The second url is for a site that includes both an md5 hash and a file size
    in the metadata, and matches an image from the first url.

    During test setup, we set MD5HSe as an alternate key type, so we generate an MD5HSe key
    when downloading the first url. While downloading the second url, we construct
    the key before downloading the image, see that it already exists, and skip the download.
    """
    setup.config.default_alternate_key_types = [MD5HSe]
    dataset_schema = make_default_schema("gallery-dl")
    # download https://inkbunny.net/s/3783696
    # download https://e621.net/posts/6086319 and confirm it gets skipped
    async with (
        DatabaseConnection.open(setup.config) as conn,
        as_acm(conn.open_dataset(dataset_schema)) as dataset,
    ):
        output = await run_gallery_dl(
            setup.config,
            setup.local_repo,
            dataset,
            "https://inkbunny.net/s/3783696",
            ignore_default_config=True,
        )

        assert output.exit_code == 0, f"Expected exit code 0, got {output.exit_code}"
        assert output.post_metadata_files_processed == 1, (
            f"Expected to process 1 post metadata file, but processed {output.post_metadata_files_processed}"
        )
        assert output.submission_files_processed == 2, (
            f"Expected to process 2 submission files, but processed {output.submission_files_processed}"
        )

        output = await run_gallery_dl(
            setup.config,
            setup.local_repo,
            dataset,
            "https://e621.net/posts/6086319",
            ignore_default_config=True,
        )

        assert output.exit_code == 0, f"Expected exit code 0, got {output.exit_code}"
        assert output.post_metadata_files_processed == 1, (
            f"Expected to process 1 post metadata file, but processed {output.post_metadata_files_processed}"
        )
        assert output.submission_files_processed == 0, (
            f"Expected to process 0 submission files, but processed {output.submission_files_processed}"
        )


def test_all_registered_sources_have_test_config():
    """Ensure every source registered in category_to_source is accounted for in source_test.py."""
    registered_classes = {type(source) for source in category_to_source.values()}
    configured_classes = set(tests.keys())

    missing = sorted(cls.__name__ for cls in registered_classes - configured_classes)
    extra = sorted(cls.__name__ for cls in configured_classes - registered_classes)
    assert not missing, f"Registered sources missing from source_test.tests: {missing}"
    assert not extra, f"Unregistered sources present in source_test.tests: {extra}"

    for site, source_tests in tests.items():
        if not source_tests.import_tests:
            assert source_tests.untested_import_reason, (
                f"Source {site.source_name} has no import_tests and no untested_import_reason"
            )
        else:
            assert not source_tests.untested_import_reason, (
                f"Source {site.source_name} defines both import_tests and untested_import_reason"
            )


@pytest.mark.parametrize(("category", "source"), list(category_to_source.items()), ids=list(category_to_source.keys()))
def test_all_supported_subcategories_are_accounted_for(category: str, source: GalleryDLSource):
    """Ensure every supported subcategory for a source is either tested or explicitly marked untested."""
    site = type(source)
    source_tests = tests[site]
    supported = set(source.supported_subcategories())

    tested: set[str] = set()
    for metadata_test in source_tests.metadata_tests:
        tested.add(metadata_test.post_url.subcategory)
        for url in metadata_test.urls:
            tested.add(url.subcategory)

    untested = set(source_tests.untested_subcategories.keys())

    missing = sorted(supported - (tested | untested))
    extra_tested = sorted(tested - supported)
    extra_untested = sorted(untested - supported)
    overlap = sorted(tested & untested)

    assert not missing, f"{site.source_name}: supported subcategories missing from tests: {missing}"
    assert not extra_tested, f"{site.source_name}: metadata_tests use unsupported subcategories: {extra_tested}"
    assert not extra_untested, f"{site.source_name}: untested_subcategories contains unsupported entries: {extra_untested}"
    assert not overlap, f"{site.source_name}: subcategories are both tested and marked untested: {overlap}"


@pytest.mark.parametrize(("category", "source"), list(category_to_source.items()), ids=list(category_to_source.keys()))
def test_supported_subcategories_exist_in_gallery_dl(category: str, source: GalleryDLSource):
    """Verify every declared subcategory exists in the installed version of gallery-dl."""
    extractor_mod = inspect.getmodule(source.extractor)
    assert extractor_mod is not None, f"Could not resolve extractor module for {source.source_name}"

    valid_subcategories: set[str] = set()
    for _, cls in inspect.getmembers(extractor_mod, inspect.isclass):
        if issubclass(cls, gallery_dl.extractor.common.Extractor) and getattr(cls, "subcategory", ""):
            if cls.category == category or (
                cls.category == "" and cls.basecategory == source.extractor.basecategory
            ):
                valid_subcategories.add(cls.subcategory)

    invalid: list[str] = []
    for subcat in source.supported_subcategories():
        if subcat in valid_subcategories:
            continue
        probe_url = DYNAMIC_SUBCATEGORY_PROBES.get((category, subcat))
        if probe_url is not None:
            extractor = gallery_dl.extractor.find(probe_url)
            if extractor is not None and extractor.category == category and extractor.subcategory == subcat:
                continue
        invalid.append(subcat)

    assert not invalid, (
        f"{source.source_name} declares subcategories not found in gallery-dl {gallery_dl.__version__}: {invalid}\n"
        f"Available subcategories in {extractor_mod.__name__}: {sorted(valid_subcategories)}"
    )


def test_all_configured_urls_match_gallery_dl_extractor():
    """Verify offline that every test URL still matches the expected gallery-dl extractor category."""
    failures: list[str] = []
    for site, source_tests in tests.items():
        all_urls: list[SourceUrl] = []
        for metadata_test in source_tests.metadata_tests:
            all_urls.append(metadata_test.post_url)
            all_urls.extend(metadata_test.urls)
        for import_test in source_tests.import_tests:
            all_urls.append(import_test.post_url)
            for follow_up in import_test.follow_up_imports:
                all_urls.append(follow_up.post_url)

        for source_url in all_urls:
            extractor = gallery_dl.extractor.find(source_url.url)
            if extractor is None:
                failures.append(f"{site.source_name}: no gallery-dl extractor matched {source_url.url}")
                continue
            matched_source = category_to_source.get(extractor.category)
            if type(matched_source) is not site:
                failures.append(
                    f"{site.source_name}: {source_url.url} matched category {extractor.category!r} "
                    f"({type(matched_source).__name__ if matched_source else None}), expected {site.__name__}"
                )

    assert not failures, "Configured test URLs failed extractor matching:\n  " + "\n  ".join(failures)

