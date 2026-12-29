from __future__ import annotations

import unicodedata
from typing import Any

DETAIL_SCHEMA_VERSION = "1.0"
LIVE_CATALOG_URL = (
    "https://gioonfhbtrlqjrovqevz.supabase.co/storage/v1/object/public/"
    "open-data/catalog/open_data_catalog.json"
)
PUBLIC_STORAGE_BASE = (
    "https://gioonfhbtrlqjrovqevz.supabase.co/storage/v1/object/public/open-data"
)

GENERATION_STATUSES = {"success", "success_partial_fallback", "failed"}
DOWNLOAD_STATUSES = {"ok", "failed", "skipped", "unreachable_from_vm"}
MEANING_SOURCES = {"official_dictionary", "inferred", "unknown"}
MEANING_CONFIDENCES = {"high", "medium", "low"}
SHAPE_KINDS = {"table", "archive", "workbook", "geospatial", "document", "other"}


def detail_storage_path(manifest_path: str) -> str:
    path = str(manifest_path or "").strip().lstrip("/")
    if not path.endswith("manifest.json"):
        raise ValueError(f"manifest_path must end with manifest.json: {manifest_path}")
    return path[: -len("manifest.json")] + "detail.json"


def public_storage_url(object_path: str, *, base: str = PUBLIC_STORAGE_BASE) -> str:
    return f"{base.rstrip('/')}/{object_path.lstrip('/')}"


def unknown_column(name: str, inferred_type: str = "unknown") -> dict[str, Any]:
    return {
        "name": name,
        "inferred_type": inferred_type or "unknown",
        "meaning": None,
        "meaning_source": "unknown",
        "meaning_confidence": None,
        "dictionary_url": None,
    }


def attach_unknown_meanings(tables: list[dict[str, Any]]) -> list[dict[str, Any]]:
    decorated: list[dict[str, Any]] = []
    for table in tables:
        columns = []
        for column in table.get("columns") or []:
            if isinstance(column, dict):
                name = str(column.get("name") or "")
                inferred = str(column.get("inferred_type") or "unknown")
            else:
                name = str(column)
                inferred = "unknown"
            columns.append(unknown_column(name, inferred))
        item = dict(table)
        item["columns"] = columns
        item["column_count"] = (
            table.get("column_count") if table.get("column_count") is not None else len(columns)
        )
        decorated.append(item)
    return decorated


def _ascii_skeleton(name: str) -> str:
    return "".join(ch for ch in name if ord(ch) < 128).casefold().strip()


def _accent_stripped(name: str) -> str:
    decomposed = unicodedata.normalize("NFKD", name)
    stripped = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return stripped.casefold().strip()


def build_meaning_index(meanings: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Index map keys by exact, casefold, accent-stripped, and ASCII-skeleton forms."""
    index: dict[str, dict[str, Any]] = {}

    def remember(key: str, payload: dict[str, Any]) -> None:
        if not key:
            return
        current = index.get(key)
        if current is None:
            index[key] = payload
            return
        current_official = current.get("meaning_source") == "official_dictionary"
        new_official = payload.get("meaning_source") == "official_dictionary"
        if new_official and not current_official:
            index[key] = payload

    for raw_name, payload in meanings.items():
        if not isinstance(payload, dict):
            continue
        name = str(raw_name)
        remember(name, payload)
        remember(name.casefold(), payload)
        remember(_accent_stripped(name), payload)
        remember(_ascii_skeleton(name), payload)
    return index


def lookup_column_meaning(
    column_name: str,
    meanings: dict[str, dict[str, Any]],
    index: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    table = index if index is not None else build_meaning_index(meanings)
    for key in (
        column_name,
        column_name.casefold(),
        _accent_stripped(column_name),
        _ascii_skeleton(column_name),
    ):
        mapped = table.get(key)
        if mapped:
            return mapped
    return None


def merge_column_meanings(
    detail: dict[str, Any],
    meanings: dict[str, dict[str, Any]],
    *,
    default_source: str = "official_dictionary",
) -> dict[str, Any]:
    """Hook for a later meanings pass. Keys are column names.

    Each mapping value may include meaning, meaning_source, meaning_confidence,
    and dictionary_url. Unmapped columns keep their current meaning fields.
    Matching prefers official_dictionary entries and accepts accent-stripped names.
    """
    index = build_meaning_index(meanings)
    merged = dict(detail)
    files = []
    for file_entry in detail.get("files") or []:
        file_copy = dict(file_entry)
        tables = []
        for table in file_entry.get("tables") or []:
            table_copy = dict(table)
            columns = []
            for column in table.get("columns") or []:
                column_copy = dict(column)
                mapped = lookup_column_meaning(str(column.get("name") or ""), meanings, index)
                if mapped:
                    if "meaning" in mapped:
                        meaning = mapped.get("meaning")
                        column_copy["meaning"] = meaning if meaning not in ("", None) else None
                    source = mapped.get("meaning_source") or default_source
                    if source not in MEANING_SOURCES:
                        source = "unknown"
                    column_copy["meaning_source"] = source
                    if "meaning_confidence" in mapped:
                        column_copy["meaning_confidence"] = mapped.get("meaning_confidence")
                    if "dictionary_url" in mapped:
                        column_copy["dictionary_url"] = mapped.get("dictionary_url")
                columns.append(column_copy)
            table_copy["columns"] = columns
            tables.append(table_copy)
        file_copy["tables"] = tables
        files.append(file_copy)
    merged["files"] = files
    return merged


def apply_dataset_meanings(detail: dict[str, Any], dataset_meanings: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(dataset_meanings, dict):
        return detail
    merged = dict(detail)
    dictionary = dataset_meanings.get("dictionary")
    if isinstance(dictionary, dict) and (
        dictionary.get("source_url") or dictionary.get("filename") or dictionary.get("status")
    ):
        merged["dictionary"] = {
            "source_url": dictionary.get("source_url"),
            "filename": dictionary.get("filename"),
            "status": dictionary.get("status"),
        }
    columns = dataset_meanings.get("columns")
    if isinstance(columns, dict) and columns:
        merged = merge_column_meanings(merged, columns)
    return merged


def failed_detail(
    *,
    dataset_id: str,
    generated_at: str,
    warning_message: str,
    warning_code: str = "manifest_missing",
) -> dict[str, Any]:
    return {
        "schema_version": DETAIL_SCHEMA_VERSION,
        "dataset_id": dataset_id,
        "generated_at": generated_at,
        "generation_status": "failed",
        "warnings": [{"code": warning_code, "message": warning_message}],
        "dictionary": None,
        "files": [],
        "undownloadable_files": [],
    }


def validate_detail_shape(detail: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    if detail.get("schema_version") != DETAIL_SCHEMA_VERSION:
        errors.append("schema_version must be 1.0")
    if not isinstance(detail.get("dataset_id"), str) or not detail.get("dataset_id"):
        errors.append("dataset_id is required")
    if detail.get("generation_status") not in GENERATION_STATUSES:
        errors.append("generation_status is invalid")
    if not isinstance(detail.get("files"), list):
        errors.append("files must be a list")
    if not isinstance(detail.get("undownloadable_files"), list):
        errors.append("undownloadable_files must be a list")
    for file_entry in detail.get("files") or []:
        status = file_entry.get("download_status")
        if status not in DOWNLOAD_STATUSES:
            errors.append(f"download_status is invalid: {status}")
        shape = file_entry.get("shape") or {}
        if shape.get("kind") not in SHAPE_KINDS:
            errors.append(f"shape.kind is invalid: {shape.get('kind')}")
        for table in file_entry.get("tables") or []:
            for column in table.get("columns") or []:
                source = column.get("meaning_source")
                if source not in MEANING_SOURCES:
                    errors.append(f"meaning_source is invalid: {source}")
                confidence = column.get("meaning_confidence")
                if confidence is not None and confidence not in MEANING_CONFIDENCES:
                    errors.append(f"meaning_confidence is invalid: {confidence}")
    return errors
