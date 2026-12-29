from __future__ import annotations

import json
import os
import tempfile
import threading
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

from forest_pipelines.detail.fetch import (
    FetchOutcome,
    delete_temp_file,
    download_to_temp,
    probe_url,
)
from forest_pipelines.detail.schema import (
    DETAIL_SCHEMA_VERSION,
    LIVE_CATALOG_URL,
    attach_unknown_meanings,
    detail_storage_path,
    failed_detail,
    public_storage_url,
    validate_detail_shape,
)
from forest_pipelines.detail.select import _period_sort_key, select_full_extract_urls, series_key
from forest_pipelines.profiling import extract_schema_from_path, filename_from_url, now_iso, warning

JsonLoader = Callable[[str], dict[str, Any] | None]


def load_json_url(url: str) -> dict[str, Any] | None:
    import requests

    from forest_pipelines.datasets.url_catalog.http import BROWSER_HEADERS

    response = requests.get(url, timeout=60, headers=BROWSER_HEADERS)
    if response.status_code >= 400:
        return None
    payload = response.json()
    return payload if isinstance(payload, dict) else None


def load_live_catalog(catalog_url: str = LIVE_CATALOG_URL) -> dict[str, Any]:
    catalog = load_json_url(catalog_url)
    if not catalog:
        raise RuntimeError(f"catalog unavailable: {catalog_url}")
    return catalog


def catalog_entry(catalog: dict[str, Any], dataset_id: str) -> dict[str, Any]:
    for entry in catalog.get("datasets") or []:
        if isinstance(entry, dict) and entry.get("id") == dataset_id:
            return entry
    raise KeyError(f"dataset not in catalog: {dataset_id}")


def load_manifest_for_entry(entry: dict[str, Any]) -> tuple[dict[str, Any] | None, int | None]:
    import requests

    from forest_pipelines.datasets.url_catalog.http import BROWSER_HEADERS

    manifest_path = str(entry.get("manifest_path") or "").strip()
    url = public_storage_url(manifest_path)
    response = requests.get(url, timeout=60, headers=BROWSER_HEADERS)
    if response.status_code >= 400:
        return None, response.status_code
    payload = response.json()
    if not isinstance(payload, dict):
        return None, response.status_code
    return payload, response.status_code


def _dictionary_from_manifest(manifest: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(manifest, dict):
        return None
    meta = manifest.get("meta")
    metadata_file = meta.get("metadata_file") if isinstance(meta, dict) else None
    if not isinstance(metadata_file, dict):
        return None
    source_url = metadata_file.get("source_url")
    filename = metadata_file.get("filename") or (
        filename_from_url(str(source_url)) if source_url else None
    )
    if not source_url and not filename:
        return None
    return {
        "source_url": source_url,
        "filename": filename,
        "status": "pending",
    }


def _file_type_from_name(filename: str, content_type: str | None) -> str:
    suffix = Path(filename).suffix.lower().lstrip(".")
    if suffix:
        return suffix
    if content_type:
        lowered = content_type.lower()
        if "zip" in lowered:
            return "zip"
        if "csv" in lowered:
            return "csv"
        if "json" in lowered:
            return "json"
        if "pdf" in lowered:
            return "pdf"
        if "excel" in lowered or "spreadsheet" in lowered:
            return "xlsx"
    return "unknown"


def _empty_shape(file_type: str) -> dict[str, Any]:
    if file_type == "zip":
        return {"kind": "archive"}
    if file_type in {"xls", "xlsx", "ods"}:
        return {"kind": "workbook"}
    if file_type in {"kml", "shp", "geojson", "tif", "tiff"}:
        return {"kind": "geospatial"}
    if file_type in {"pdf", "html", "htm"}:
        return {"kind": "document"}
    if file_type in {"csv", "txt", "tsv", "json"}:
        return {"kind": "table"}
    return {"kind": "other"}


def _undownloadable(item: dict[str, Any], outcome: FetchOutcome) -> dict[str, Any]:
    payload = {
        "source_url": item.get("source_url"),
        "filename": item.get("filename") or filename_from_url(str(item.get("source_url") or "")),
        "reason": outcome.reason or outcome.download_status,
    }
    if outcome.vm_tls_failure or outcome.download_status == "unreachable_from_vm":
        payload["vm_tls_failure"] = True
    return payload


def _extract_downloaded(
    outcome: FetchOutcome,
    *,
    filename: str,
) -> dict[str, Any]:
    assert outcome.path is not None
    schema = extract_schema_from_path(
        outcome.path,
        filename=filename,
        sampled=outcome.sampled,
    )
    tables = attach_unknown_meanings(schema.get("tables") or [])
    warnings = list(schema.get("profile_warnings") or [])
    if outcome.sampled:
        warnings.append(
            warning("sampled_large_file", "Large source file was sampled for schema extraction.")
        )
    if outcome.relaxed_tls:
        warnings.append(warning("relaxed_tls", "Source required relaxed TLS verification."))
    if outcome.used_alternate_path:
        warnings.append(
            warning("alternate_fetch_path", "Primary VM fetch failed; an alternate path was used.")
        )
    return {
        "file_type": schema.get("file_type") or _file_type_from_name(filename, outcome.content_type),
        "shape": schema.get("shape") or _empty_shape(_file_type_from_name(filename, outcome.content_type)),
        "tables": tables,
        "warnings": warnings,
    }


def _profile_item_full(
    item: dict[str, Any],
    tmp_dir: Path,
) -> tuple[dict[str, Any], FetchOutcome, dict[str, Any] | None]:
    source_url = str(item.get("source_url") or "")
    filename = str(item.get("filename") or filename_from_url(source_url))
    outcome = download_to_temp(source_url, tmp_dir, filename=filename)
    extracted = None
    try:
        if outcome.download_status == "ok" and outcome.path is not None:
            try:
                extracted = _extract_downloaded(outcome, filename=filename)
            except Exception as exc:
                file_type = item.get("format") or _file_type_from_name(filename, outcome.content_type)
                extracted = {
                    "file_type": file_type,
                    "shape": _empty_shape(str(file_type)),
                    "tables": [],
                    "warnings": [
                        warning(
                            "schema_extract_failed",
                            f"Schema extraction failed: {type(exc).__name__}: {exc}",
                        )
                    ],
                }
    finally:
        delete_temp_file(outcome.path)
        outcome.path = None
    file_type = (
        (extracted or {}).get("file_type")
        or item.get("format")
        or _file_type_from_name(filename, outcome.content_type)
    )
    record = {
        "filename": filename,
        "source_url": source_url,
        "period": item.get("period"),
        "file_type": file_type,
        "content_type": outcome.content_type or item.get("content_type"),
        "size_bytes": outcome.size_bytes if outcome.size_bytes is not None else item.get("size_bytes"),
        "download_status": outcome.download_status,
        "shape": (extracted or {}).get("shape") or _empty_shape(str(file_type)),
        "tables": (extracted or {}).get("tables") or [],
    }
    return record, outcome, extracted


def _probe_item(item: dict[str, Any]) -> tuple[dict[str, Any], FetchOutcome]:
    source_url = str(item.get("source_url") or "")
    filename = str(item.get("filename") or filename_from_url(source_url))
    outcome = probe_url(source_url)
    file_type = item.get("format") or _file_type_from_name(filename, outcome.content_type)
    status = "skipped" if outcome.download_status == "ok" else outcome.download_status
    record = {
        "filename": filename,
        "source_url": source_url,
        "period": item.get("period"),
        "file_type": file_type,
        "content_type": outcome.content_type or item.get("content_type"),
        "size_bytes": outcome.size_bytes if outcome.size_bytes is not None else item.get("size_bytes"),
        "download_status": status,
        "shape": _empty_shape(str(file_type)),
        "tables": [],
    }
    return record, outcome


def _header_columns_from_sample(item: dict[str, Any], tmp_dir: Path) -> list[str] | None:
    filename = str(item.get("filename") or "")
    suffix = Path(filename).suffix.lower()
    if suffix not in {".csv", ".txt", ".tsv"}:
        return None
    source_url = str(item.get("source_url") or "")
    outcome = download_to_temp(
        source_url,
        tmp_dir,
        filename=filename,
        sample_if_larger_than=0,
    )
    try:
        if outcome.download_status != "ok" or outcome.path is None:
            return None
        schema = extract_schema_from_path(outcome.path, filename=filename, sampled=True)
        tables = schema.get("tables") or []
        if not tables:
            return None
        return [str(col.get("name")) for col in tables[0].get("columns") or []]
    except Exception:
        return None
    finally:
        delete_temp_file(outcome.path)


def build_detail_document(
    *,
    dataset_id: str,
    manifest: dict[str, Any] | None,
    manifest_http_status: int | None = None,
    logger: Any = None,
) -> dict[str, Any]:
    generated_at = now_iso()
    if manifest is None:
        status = manifest_http_status or "missing"
        return failed_detail(
            dataset_id=dataset_id,
            generated_at=generated_at,
            warning_message=f"Published manifest is missing (HTTP {status}).",
        )

    items = [item for item in (manifest.get("items") or []) if isinstance(item, dict)]
    full_urls = select_full_extract_urls(items, dataset_id=dataset_id)
    files: list[dict[str, Any]] = []
    undownloadable: list[dict[str, Any]] = []
    warnings: list[Any] = []
    extracted_by_series: dict[str, dict[str, Any]] = {}
    partial = False

    with tempfile.TemporaryDirectory(prefix="forest-detail-") as tmp:
        tmp_dir = Path(tmp)
        remaining: list[dict[str, Any]] = []
        for item in items:
            source_url = str(item.get("source_url") or "")
            if not source_url:
                continue
            if source_url in full_urls:
                if logger:
                    logger.info("Full schema extract: %s %s", dataset_id, source_url)
                record, outcome, extracted = _profile_item_full(item, tmp_dir)
                files.append(record)
                if extracted:
                    extracted_by_series[series_key(item)] = extracted
                    warnings.extend(extracted.get("warnings") or [])
                    if any(
                        isinstance(item_warning, dict)
                        and item_warning.get("code") == "schema_extract_failed"
                        for item_warning in extracted.get("warnings") or []
                    ):
                        partial = True
                if outcome.download_status != "ok":
                    undownloadable.append(_undownloadable(item, outcome))
                    partial = True
            else:
                remaining.append(item)

        still_remaining: list[dict[str, Any]] = []
        fallback_counts: dict[str, int] = {}
        remaining_by_series: dict[str, list[dict[str, Any]]] = {}
        for item in remaining:
            remaining_by_series.setdefault(series_key(item), []).append(item)
        for key, group in remaining_by_series.items():
            newest_first = sorted(group, key=_period_sort_key, reverse=True)
            for item in newest_first:
                if key not in extracted_by_series and fallback_counts.get(key, 0) < 3:
                    fallback_counts[key] = fallback_counts.get(key, 0) + 1
                    if logger:
                        logger.info(
                            "Latest series extract missing; fallback full extract: %s %s",
                            dataset_id,
                            item.get("source_url"),
                        )
                    record, outcome, extracted = _profile_item_full(item, tmp_dir)
                    files.append(record)
                    if extracted:
                        extracted_by_series[key] = extracted
                        warnings.extend(extracted.get("warnings") or [])
                    if outcome.download_status != "ok":
                        undownloadable.append(_undownloadable(item, outcome))
                        partial = True
                    continue
                still_remaining.append(item)
        remaining = still_remaining

        tls_lock = threading.Lock()
        tls_failures: dict[str, int] = defaultdict(int)

        def probe_one(item: dict[str, Any]) -> tuple[dict[str, Any], FetchOutcome, dict[str, Any]]:
            source_url = str(item.get("source_url") or "")
            host = urlparse(source_url).netloc.lower()
            with tls_lock:
                tripped = tls_failures[host] >= 6
            if tripped:
                filename = str(item.get("filename") or filename_from_url(source_url))
                file_type = item.get("format") or _file_type_from_name(filename, item.get("content_type"))
                outcome = FetchOutcome(
                    download_status="failed",
                    reason="SSLError: repeated TLS failures from this host",
                    content_type=item.get("content_type"),
                    size_bytes=item.get("size_bytes"),
                )
                record = {
                    "filename": filename,
                    "source_url": source_url,
                    "period": item.get("period"),
                    "file_type": file_type,
                    "content_type": item.get("content_type"),
                    "size_bytes": item.get("size_bytes"),
                    "download_status": "failed",
                    "shape": _empty_shape(str(file_type)),
                    "tables": [],
                }
                return record, outcome, item
            record, outcome = _probe_item(item)
            reason = str(outcome.reason or "")
            tls_failed = outcome.download_status != "ok" and (
                "ssl" in reason.lower() or "tls" in reason.lower()
            )
            with tls_lock:
                if tls_failed:
                    tls_failures[host] += 1
                elif outcome.download_status == "ok" or outcome.http_status:
                    tls_failures[host] = 0
            return record, outcome, item

        probed: list[tuple[dict[str, Any], FetchOutcome, dict[str, Any]]] = []
        if remaining:
            if logger:
                logger.info("Probing %s remaining files for %s", len(remaining), dataset_id)
            workers = min(6, len(remaining))
            done = 0
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [pool.submit(probe_one, item) for item in remaining]
                for future in as_completed(futures):
                    probed.append(future.result())
                    done += 1
                    if logger and (done == len(remaining) or done % 50 == 0):
                        logger.info("Probed %s/%s remaining files for %s", done, len(remaining), dataset_id)

        for record, outcome, item in probed:
            if outcome.download_status != "ok":
                files.append(record)
                undownloadable.append(_undownloadable(item, outcome))
                partial = True
                continue
            latest = extracted_by_series.get(series_key(item))
            latest_columns = None
            if latest and latest.get("tables"):
                latest_columns = [
                    str(col.get("name")) for col in latest["tables"][0].get("columns") or []
                ]
            manifest_columns = item.get("columns") if isinstance(item.get("columns"), list) else None
            sampled_columns = None
            if not (
                manifest_columns
                and latest_columns
                and [str(col) for col in manifest_columns] == latest_columns
            ):
                sampled_columns = _header_columns_from_sample(item, tmp_dir)
            elif manifest_columns:
                sampled_columns = [str(col) for col in manifest_columns]
            differs = bool(
                sampled_columns is not None
                and latest_columns is not None
                and sampled_columns != latest_columns
            )
            if differs:
                if logger:
                    logger.info("Schema differs; full extract: %s", item.get("source_url"))
                full_record, full_outcome, extracted = _profile_item_full(item, tmp_dir)
                files.append(full_record)
                if extracted:
                    extracted_by_series[series_key(item)] = extracted
                if full_outcome.download_status != "ok":
                    undownloadable.append(_undownloadable(item, full_outcome))
                    partial = True
                continue
            if latest and sampled_columns is None:
                # historical zip/workbook partitions reuse the latest extracted schema
                record["shape"] = latest.get("shape") or record["shape"]
                record["tables"] = latest.get("tables") or []
                record["file_type"] = latest.get("file_type") or record["file_type"]
            elif latest and sampled_columns is not None and latest_columns == sampled_columns:
                record["shape"] = latest.get("shape") or record["shape"]
                record["tables"] = latest.get("tables") or []
            files.append(record)

    # keep files in manifest order
    order = {
        str(item.get("source_url")): index
        for index, item in enumerate(items)
        if item.get("source_url")
    }
    files.sort(key=lambda entry: order.get(str(entry.get("source_url")), 10**9))

    if any(file_entry.get("download_status") in {"failed", "unreachable_from_vm"} for file_entry in files):
        partial = True
    generation_status = "success_partial_fallback" if partial or warnings else "success"
    if not files and items:
        generation_status = "failed"
        partial = True

    detail = {
        "schema_version": DETAIL_SCHEMA_VERSION,
        "dataset_id": dataset_id,
        "generated_at": generated_at,
        "generation_status": generation_status,
        "warnings": warnings,
        "dictionary": _dictionary_from_manifest(manifest),
        "files": files,
        "undownloadable_files": undownloadable,
    }
    shape_errors = validate_detail_shape(detail)
    if shape_errors:
        detail["warnings"] = list(detail["warnings"]) + [
            warning("schema_validation", "; ".join(shape_errors))
        ]
        if detail["generation_status"] == "success":
            detail["generation_status"] = "success_partial_fallback"
    return detail


def write_detail_json(detail: dict[str, Any], output_path: Path) -> Path:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(detail, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return output_path


def credentials_available() -> bool:
    return bool(os.getenv("SUPABASE_URL", "").strip() and os.getenv("SUPABASE_SERVICE_ROLE_KEY", "").strip())


def publish_detail_json(detail: dict[str, Any], manifest_path: str, logger: Any = None) -> str:
    if not credentials_available():
        raise RuntimeError("SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are required to publish")
    from forest_pipelines.storage.supabase_storage import SupabaseStorage

    storage = SupabaseStorage.from_env(logger=logger, bucket_open_data=os.getenv("SUPABASE_BUCKET_OPEN_DATA", "open-data"))
    object_path = detail_storage_path(manifest_path)
    payload = json.dumps(detail, ensure_ascii=False, indent=2).encode("utf-8")
    storage.upload_bytes(
        object_path=object_path,
        data=payload,
        content_type="application/json",
        upsert=True,
    )
    return storage.public_url(object_path)


def build_detail_for_dataset(
    dataset_id: str,
    *,
    output_dir: Path,
    catalog: dict[str, Any] | None = None,
    catalog_url: str = LIVE_CATALOG_URL,
    publish: bool = False,
    logger: Any = None,
) -> dict[str, Any]:
    catalog = catalog or load_live_catalog(catalog_url)
    entry = catalog_entry(catalog, dataset_id)
    manifest_path = str(entry.get("manifest_path") or "")
    manifest, http_status = load_manifest_for_entry(entry)
    if logger:
        logger.info(
            "Building detail for %s manifest_status=%s",
            dataset_id,
            http_status,
        )
    detail = build_detail_document(
        dataset_id=dataset_id,
        manifest=manifest,
        manifest_http_status=http_status,
        logger=logger,
    )
    local_path = output_dir / detail_storage_path(manifest_path)
    write_detail_json(detail, local_path)
    published_url = None
    publish_skipped = None
    if publish:
        if not credentials_available():
            publish_skipped = "SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are absent; publish skipped"
            if logger:
                logger.warning(publish_skipped)
        else:
            published_url = publish_detail_json(detail, manifest_path, logger=logger)
    return {
        "dataset_id": dataset_id,
        "manifest_path": manifest_path,
        "detail_path": detail_storage_path(manifest_path),
        "local_path": str(local_path),
        "generation_status": detail.get("generation_status"),
        "file_count": len(detail.get("files") or []),
        "undownloadable_count": len(detail.get("undownloadable_files") or []),
        "published_url": published_url,
        "publish_skipped": publish_skipped,
        "detail": detail,
    }


def build_detail_all(
    *,
    output_dir: Path,
    catalog_url: str = LIVE_CATALOG_URL,
    publish: bool = False,
    logger: Any = None,
    dataset_ids: list[str] | None = None,
    skip_existing: bool = False,
) -> dict[str, Any]:
    catalog = load_live_catalog(catalog_url)
    entries = [entry for entry in (catalog.get("datasets") or []) if isinstance(entry, dict)]
    if dataset_ids:
        wanted = set(dataset_ids)
        entries = [entry for entry in entries if entry.get("id") in wanted]
    results = []
    failures = []
    for entry in entries:
        dataset_id = str(entry.get("id") or "")
        manifest_path = str(entry.get("manifest_path") or "")
        existing = output_dir / detail_storage_path(manifest_path) if manifest_path else None
        if skip_existing and existing is not None and existing.is_file():
            results.append(
                {
                    "dataset_id": dataset_id,
                    "manifest_path": manifest_path,
                    "detail_path": detail_storage_path(manifest_path),
                    "local_path": str(existing),
                    "generation_status": "skipped_existing",
                    "file_count": None,
                    "undownloadable_count": None,
                    "published_url": None,
                    "publish_skipped": None,
                }
            )
            continue
        try:
            result = build_detail_for_dataset(
                dataset_id,
                output_dir=output_dir,
                catalog=catalog,
                catalog_url=catalog_url,
                publish=publish,
                logger=logger,
            )
            result.pop("detail", None)
            results.append(result)
        except Exception as exc:
            failures.append({"dataset_id": dataset_id, "error": f"{type(exc).__name__}: {exc}"})
            if logger:
                logger.exception("Detail build failed for %s", dataset_id)
    summary = {
        "generated_at": now_iso(),
        "catalog_url": catalog_url,
        "dataset_count": len(entries),
        "built": len(results),
        "failed": len(failures),
        "publish": publish,
        "credentials_available": credentials_available(),
        "results": results,
        "failures": failures,
    }
    write_detail_json(summary, output_dir / "_summary.json")
    return summary
