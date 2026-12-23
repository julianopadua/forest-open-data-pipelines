from __future__ import annotations

import inspect
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import forest_pipelines.cli as cli_module
from forest_pipelines.cli import _merge_incremental_manifest_items, _run_dataset_sync
from forest_pipelines.manifests.build_manifest import build_manifest
from forest_pipelines.registry.datasets import RUNNERS


def test_registered_dataset_runners_do_not_upload_payload_files() -> None:
    repo = Path(__file__).resolve().parents[1]
    src = repo / "src"
    if str(src) not in sys.path:
        sys.path.insert(0, str(src))

    offenders: list[str] = []
    for dataset_id, runner in RUNNERS.items():
        module = inspect.getmodule(runner)
        if module is None or module.__file__ is None:
            continue
        path = Path(module.__file__)
        if "datasets" not in path.parts:
            continue
        text = path.read_text(encoding="utf-8")
        if "storage.upload_file(" in text or "stream_download(" in text:
            offenders.append(f"{dataset_id}: {path.relative_to(repo)}")

    assert offenders == []


def test_manifest_builder_keeps_official_urls_and_removes_legacy_fields() -> None:
    manifest = build_manifest(
        "dataset",
        "Dataset",
        "https://source.test/page",
        "source/dataset",
        [
            {
                "kind": "data",
                "period": "2024",
                "filename": "data.csv",
                "source_url": "https://source.test/data.csv",
                "public_url": "https://storage.test/data.csv",
                "storage_path": "source/dataset/data.csv",
            }
        ],
        meta={
            "metadata_file": {
                "filename": "dictionary.txt",
                "source_url": "https://source.test/dictionary.txt",
                "public_url": "https://storage.test/dictionary.txt",
                "storage_path": "source/dataset/dictionary.txt",
            }
        },
    )

    item = manifest["items"][0]
    metadata_file = manifest["meta"]["metadata_file"]
    assert item["source_url"] == "https://source.test/data.csv"
    assert metadata_file["source_url"] == "https://source.test/dictionary.txt"
    assert "public_url" not in item
    assert "storage_path" not in item
    assert "public_url" not in metadata_file
    assert "storage_path" not in metadata_file


def test_manifest_builder_rejects_storage_object_urls() -> None:
    with pytest.raises(ValueError, match="official source"):
        build_manifest(
            "dataset", "Dataset", "https://source.test/page", "source/dataset",
            [{"kind": "data", "period": "2024", "filename": "data.csv",
              "source_url": "https://example.supabase.co/storage/v1/object/public/open-data/data.csv"}],
            meta={},
        )


def test_manifest_builder_requires_explicit_source_url() -> None:
    with pytest.raises(ValueError, match="missing required source_url"):
        build_manifest(
            "dataset", "Dataset", "https://source.test/page", "source/dataset",
            [{"kind": "data", "period": "2024", "filename": "data.csv",
              "public_url": "https://example.supabase.co/storage/v1/object/public/open-data/data.csv"}],
            meta={},
        )


def test_manifest_builder_rejects_storage_metadata_url() -> None:
    with pytest.raises(ValueError, match="official source"):
        build_manifest(
            "dataset", "Dataset", "https://source.test/page", "source/dataset",
            [{"kind": "data", "period": "2024", "filename": "data.csv",
              "source_url": "https://source.test/data.csv"}],
            meta={"metadata_file": {
                "filename": "dictionary.txt",
                "source_url": "https://example.supabase.co/storage/v1/object/public/open-data/meta/dictionary.txt",
            }},
        )


def test_incremental_manifest_merge_retains_existing_source_urls() -> None:
    class Logger:
        def info(self, *args: object, **kwargs: object) -> None:
            return None

        def warning(self, *args: object, **kwargs: object) -> None:
            return None

    current = build_manifest(
        "dataset",
        "Dataset",
        "https://source.test/page",
        "source/dataset",
        [
            {
                "kind": "data",
                "period": "2025",
                "filename": "new.csv",
                "source_url": "https://source.test/new.csv",
                "profile_status": "ok",
                "profile_warnings": [],
            }
        ],
        meta={},
    )
    existing = build_manifest(
        "dataset",
        "Dataset",
        "https://source.test/page",
        "source/dataset",
        [
            {
                "kind": "data",
                "period": "2024",
                "filename": "old.csv",
                "source_url": "https://source.test/old.csv",
                "profile_status": "ok",
                "profile_warnings": [],
            }
        ],
        meta={},
    )
    existing["items"].append(
        {
            "kind": "data",
            "period": "2023",
            "filename": "legacy.csv",
            "source_url": "https://example.supabase.co/storage/v1/object/public/open-data/data/legacy.csv",
        }
    )

    merged = _merge_incremental_manifest_items(
        current_manifest=current,
        existing_manifest=existing,
        logger=Logger(),
    )

    assert [item["source_url"] for item in merged["items"]] == [
        "https://source.test/new.csv",
        "https://source.test/old.csv",
    ]


def test_replace_manifest_items_does_not_retain_stale_source_urls(monkeypatch) -> None:
    class Logger:
        def info(self, *args: object, **kwargs: object) -> None:
            return None

        def warning(self, *args: object, **kwargs: object) -> None:
            return None

    uploaded: dict[str, object] = {}

    class Storage:
        def download_bytes(self, path: str) -> bytes:
            existing = build_manifest(
                "dataset",
                "Dataset",
                "https://source.test/page",
                "source/dataset",
                [
                    {
                        "kind": "data",
                        "period": "Atual",
                        "filename": "old.csv",
                        "source_url": "https://source.test/old.csv",
                        "profile_status": "skipped",
                        "profile_warnings": [],
                    }
                ],
                meta={},
            )
            return json.dumps(existing).encode("utf-8")

        def upload_bytes(self, **kwargs: object) -> None:
            uploaded.update(kwargs)

        def public_url(self, path: str) -> str:
            return f"https://storage.test/{path}"

    def runner(**kwargs: object) -> dict:
        manifest = build_manifest(
            "dataset",
            "Dataset",
            "https://source.test/page",
            "source/dataset",
            [
                {
                    "kind": "data",
                    "period": "Atual",
                    "filename": "new.csv",
                    "source_url": "https://source.test/new.csv",
                    "profile_status": "skipped",
                    "profile_warnings": [],
                }
            ],
            meta={},
        )
        manifest["_cli_replace_manifest_items"] = True
        return manifest

    monkeypatch.setattr(cli_module, "get_dataset_runner", lambda dataset_id: runner)

    manifest = _run_dataset_sync(
        dataset_id="dataset",
        settings=SimpleNamespace(),
        storage=Storage(),
        logger=Logger(),
        latest_months=None,
        force_profile=False,
        existing_manifest_path="source/dataset/manifest.json",
    )

    assert [item["source_url"] for item in manifest["items"]] == [
        "https://source.test/new.csv"
    ]
    assert "_cli_replace_manifest_items" not in manifest
    uploaded_manifest = json.loads(uploaded["data"])
    assert [item["source_url"] for item in uploaded_manifest["items"]] == [
        "https://source.test/new.csv"
    ]


def test_force_profile_bypasses_existing_manifest_download(monkeypatch) -> None:
    class Logger:
        def info(self, *args: object, **kwargs: object) -> None:
            return None

    class Storage:
        def download_bytes(self, path: str) -> bytes:
            raise AssertionError("existing manifest should not be downloaded")

        def upload_bytes(self, **kwargs: object) -> None:
            return None

        def public_url(self, path: str) -> str:
            return f"https://storage.test/{path}"

    def runner(**kwargs: object) -> dict:
        return build_manifest(
            "dataset",
            "Dataset",
            "https://source.test/page",
            "source/dataset",
            [
                {
                    "kind": "data",
                    "period": "2025",
                    "filename": "data.csv",
                    "source_url": "https://source.test/data.csv",
                    "profile_status": "ok",
                    "profile_warnings": [],
                }
            ],
            meta={},
        )

    monkeypatch.setattr(cli_module, "get_dataset_runner", lambda dataset_id: runner)

    manifest = _run_dataset_sync(
        dataset_id="dataset",
        settings=SimpleNamespace(),
        storage=Storage(),
        logger=Logger(),
        latest_months=None,
        force_profile=True,
        existing_manifest_path="source/dataset/manifest.json",
    )

    assert manifest["dataset_id"] == "dataset"
