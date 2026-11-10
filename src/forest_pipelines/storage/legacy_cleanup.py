from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Iterable
from urllib.parse import unquote, urlsplit

DATASET_PREFIXES = frozenset({"anp", "cvm", "eia", "inmet", "inpe", "mma"})
RAW_META_SUFFIXES = frozenset({".csv", ".pdf", ".txt", ".xls", ".xlsx", ".zip"})
@dataclass(frozen=True)
class StorageObject:
    path: str
    size_bytes: int


def is_legacy_object(path: str) -> bool:
    parts = path.split("/")
    if len(parts) < 3:
        return False
    if parts[:3] == ["news", "noticias-agricolas", "snapshots"]:
        return True
    if parts[0] not in DATASET_PREFIXES:
        return False
    if "data" in parts[1:-1]:
        return True
    return any(path.lower().endswith(suffix) for suffix in RAW_META_SUFFIXES)


def _row_size(row: dict[str, Any]) -> int:
    metadata = row.get("metadata")
    if not isinstance(metadata, dict) or metadata.get("size") is None:
        raise RuntimeError(f"Storage object {row.get('name')} has no reported size")
    try:
        size = int(metadata["size"])
    except (TypeError, ValueError):
        raise RuntimeError(f"Storage object {row.get('name')} has an invalid size") from None
    if size < 0:
        raise RuntimeError(f"Storage object {row.get('name')} has a negative size")
    return size


def list_objects(bucket_client: Any) -> list[StorageObject]:
    objects: list[StorageObject] = []
    visited: set[str] = set()

    def visit(prefix: str) -> None:
        if prefix in visited:
            return
        visited.add(prefix)
        offset = 0
        while True:
            rows = bucket_client.list(
                prefix,
                {"limit": 100, "offset": offset, "sortBy": {"column": "name", "order": "asc"}},
            )
            if not isinstance(rows, list):
                raise RuntimeError(f"Storage listing returned an invalid response at {prefix}")
            for row in rows:
                if not isinstance(row, dict) or not isinstance(row.get("name"), str):
                    raise RuntimeError(f"Storage listing returned an invalid object at {prefix}")
                path = f"{prefix}/{row['name']}" if prefix else row["name"]
                if row.get("id") is None and row.get("metadata") is None:
                    visit(path)
                else:
                    objects.append(StorageObject(path=path, size_bytes=_row_size(row)))
            if len(rows) < 100:
                break
            offset += len(rows)

    visit("")
    return sorted(objects, key=lambda obj: obj.path)


def _storage_path_from_reference(value: str, bucket: str) -> str | None:
    value = unquote(value)
    if value.startswith(f"{bucket}/"):
        return value[len(bucket) + 1:]
    parsed = urlsplit(value)
    for access in ("public", "authenticated", "sign"):
        marker = f"/storage/v1/object/{access}/{bucket}/"
        position = parsed.path.find(marker)
        if position >= 0:
            return parsed.path[position + len(marker):]
    return None


def referenced_legacy_paths(payload: Any, bucket: str, candidates: set[str]) -> set[str]:
    found: set[str] = set()

    def visit(node: Any) -> None:
        if isinstance(node, dict):
            for value in node.values():
                visit(value)
        elif isinstance(node, list):
            for value in node:
                visit(value)
        elif isinstance(node, str):
            path = _storage_path_from_reference(node, bucket)
            if node in candidates:
                found.add(node)
            elif path in candidates:
                found.add(path)

    visit(payload)
    return found


def audit_references(bucket_client: Any, bucket: str, objects: Iterable[StorageObject]) -> set[str]:
    all_objects = list(objects)
    candidates = {obj.path for obj in all_objects if is_legacy_object(obj.path)}
    json_paths = [obj.path for obj in all_objects if obj.path not in candidates and obj.path.endswith(".json")]

    def scan(path: str) -> set[str]:
        raw = bucket_client.download(path)
        if not isinstance(raw, (bytes, bytearray)):
            raise RuntimeError(f"Could not read JSON object {path}")
        payload = json.loads(raw)
        return referenced_legacy_paths(payload, bucket, candidates)

    referenced: set[str] = set()
    with ThreadPoolExecutor(max_workers=8) as pool:
        for paths in pool.map(scan, json_paths):
            referenced.update(paths)
    return referenced


def inventory_snapshot(project_ref: str, bucket: str, objects: Iterable[StorageObject]) -> dict[str, Any]:
    listed = sorted(objects, key=lambda obj: obj.path)
    return {
        "project_ref": project_ref,
        "bucket": bucket,
        "objects": [
            {"path": obj.path, "size_bytes": obj.size_bytes, "legacy_candidate": is_legacy_object(obj.path)}
            for obj in listed
        ],
    }


def candidate_snapshot(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {"path": obj["path"], "size_bytes": obj["size_bytes"]}
        for obj in snapshot["objects"]
        if is_legacy_object(obj["path"])
    ]
