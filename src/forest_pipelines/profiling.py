from __future__ import annotations

import csv
import gzip
import hashlib
import json
import tempfile
import zipfile
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Iterator, Literal
from urllib.parse import unquote, urlparse

import pandas as pd
import requests

# CVM and similar official CSVs can contain text fields larger than the default 128 KiB limit.
try:
    csv.field_size_limit(16 * 1024 * 1024)
except OverflowError:
    csv.field_size_limit(2**31 - 1)

ProfileStatus = Literal["ok", "partial", "failed", "skipped"]
FreshnessPrecision = Literal["date", "datetime"]

TABULAR_SUFFIXES = {".csv", ".txt", ".tsv"}
EXCEL_SUFFIXES = {".xls", ".xlsx"}
ODS_SUFFIXES = {".ods"}
ARCHIVE_SUFFIXES = {".zip"}
JSON_SUFFIXES = {".json", ".geojson"}
XML_SUFFIXES = {".xml"}
PDF_SUFFIXES = {".pdf"}
HTML_SUFFIXES = {".html", ".htm"}
KML_SUFFIXES = {".kml"}
SHAPEFILE_SUFFIXES = {".shp", ".dbf"}
RASTER_SUFFIXES = {".tif", ".tiff", ".gpkg"}
GEOSPATIAL_SUFFIXES = {".tif", ".tiff", ".shp", ".gpkg", ".kml", ".geojson"}
DETAIL_ARCHIVE_MEMBER_CAP = 64
SAMPLE_ROW_LIMIT = 200
LARGE_FILE_SAMPLE_BYTES = 8 * 1024 * 1024

PROFILE_CACHE_FIELDS = {
    "size_bytes",
    "sha256",
    "row_count",
    "column_count",
    "columns",
    "content_type",
    "format",
    "last_modified",
    "profiled_at",
    "profile_status",
    "profile_warnings",
    "archive_profile",
}

_PROFILE_CACHE: ContextVar[dict[str, dict[str, Any]] | None] = ContextVar(
    "forest_profile_cache",
    default=None,
)


@dataclass(frozen=True)
class ProfileOptions:
    timeout_s: int = 180
    keep_local: bool = False
    max_archive_members: int = 8


@dataclass(frozen=True)
class FreshnessSignal:
    source_modified_at: datetime
    precision: FreshnessPrecision
    method: str
    raw_label: str


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def filename_from_url(url: str, fallback: str = "download") -> str:
    try:
        path = unquote(urlparse(url).path)
        name = Path(path).name
        return name or fallback
    except Exception:
        return fallback


def warning(code: str, message: str) -> dict[str, str]:
    return {"code": code, "message": message}


def _is_url_only_sentinel(profile: dict[str, Any]) -> bool:
    # Items emitted by the legacy URL-only contract carry sentinel checksums
    # and zero sizes. They are not a real profile; reusing them across syncs
    # would suppress every subsequent reprofile and freeze the cache to
    # placeholder data. Treat them as a cache miss so the runner downloads
    # the resource and produces real profile_status, sha256, size_bytes,
    # content_type, format, last_modified, profiled_at, and where applicable
    # row_count / column_count / columns / archive_profile.
    sha = profile.get("sha256")
    if isinstance(sha, str) and sha.strip().lower() == "external":
        return True
    if profile.get("size_bytes") == 0 and not profile.get("sha256"):
        return True
    if profile.get("profile_status") == "skipped" and not profile.get("profiled_at"):
        return True
    return False


def profile_cache_from_manifest(manifest: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    if not isinstance(manifest, dict):
        return {}

    candidates: list[dict[str, Any]] = []
    items = manifest.get("items")
    if isinstance(items, list):
        candidates.extend(item for item in items if isinstance(item, dict))

    meta = manifest.get("meta")
    if isinstance(meta, dict) and isinstance(meta.get("metadata_file"), dict):
        candidates.append(meta["metadata_file"])

    cache: dict[str, dict[str, Any]] = {}
    for raw in candidates:
        source_url = raw.get("source_url")
        if not isinstance(source_url, str) or not source_url.strip():
            continue
        profile = {
            key: value
            for key, value in raw.items()
            if key in PROFILE_CACHE_FIELDS and value is not None
        }
        if not profile:
            continue
        if _is_url_only_sentinel(profile):
            continue
        cache[source_url] = profile
    return cache


@contextmanager
def use_profile_cache(cache: dict[str, dict[str, Any]] | None) -> Iterator[None]:
    token = _PROFILE_CACHE.set(dict(cache) if cache else None)
    try:
        yield
    finally:
        _PROFILE_CACHE.reset(token)


def _profile_cache_hit(source_url: str) -> dict[str, Any] | None:
    cache = _PROFILE_CACHE.get()
    if not cache:
        return None
    profile = cache.get(source_url)
    return dict(profile) if isinstance(profile, dict) else None


def _parse_iso_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _parse_http_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = parsedate_to_datetime(value.strip())
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _source_signal_allows_cache(
    cached: dict[str, Any],
    freshness_signal: FreshnessSignal,
) -> bool:
    profiled_at = _parse_iso_datetime(cached.get("profiled_at"))
    if profiled_at is None:
        return False
    source_modified_at = freshness_signal.source_modified_at
    if source_modified_at.tzinfo is None:
        source_modified_at = source_modified_at.replace(tzinfo=timezone.utc)
    else:
        source_modified_at = source_modified_at.astimezone(timezone.utc)
    if freshness_signal.precision == "date":
        return profiled_at.date() >= source_modified_at.date()
    return profiled_at >= source_modified_at


def freshness_signal_allows_cache(
    cached_profile: dict[str, Any],
    freshness_signal: FreshnessSignal,
) -> bool:
    return _source_signal_allows_cache(cached_profile, freshness_signal)


def _same_http_datetime(left: Any, right: Any) -> bool:
    parsed_left = _parse_http_datetime(left)
    parsed_right = _parse_http_datetime(right)
    if parsed_left is not None and parsed_right is not None:
        return parsed_left == parsed_right
    return str(left or "").strip() == str(right or "").strip()


def _int_header(value: Any) -> int | None:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _http_headers_allow_cache(cached: dict[str, Any], headers: Any) -> bool:
    response_last_modified = headers.get("Last-Modified") if headers else None
    cached_last_modified = cached.get("last_modified")
    if not response_last_modified or not cached_last_modified:
        return False
    if not _same_http_datetime(response_last_modified, cached_last_modified):
        return False
    response_size = _int_header(headers.get("Content-Length") if headers else None)
    cached_size = cached.get("size_bytes")
    if response_size is not None and cached_size is not None:
        return response_size == cached_size
    return True


def _format_from_filename(filename: str) -> str:
    suffix = Path(filename).suffix.lower().lstrip(".")
    return suffix or "unknown"


def _hash_file(path: Path) -> tuple[int, str]:
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            if not chunk:
                continue
            size += len(chunk)
            h.update(chunk)
    return size, h.hexdigest()


def _text_sample(path: Path, size: int = 65536) -> str:
    raw = path.read_bytes()[:size]
    for encoding in ("utf-8-sig", "utf-8", "latin-1", "cp1252"):
        try:
            return raw.decode(encoding)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="ignore")


def _detect_delimiter(sample: str, suffix: str) -> str:
    if suffix == ".tsv":
        return "\t"
    header = ""
    for line in sample.splitlines():
        if line.strip():
            header = line
            break
    header_counts = {delimiter: header.count(delimiter) for delimiter in (";", ",", "|", "\t")}
    best = max(header_counts, key=header_counts.get)
    if header_counts[best] > 0:
        return best
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=";,|\t")
        return dialect.delimiter
    except csv.Error:
        if sample.count(";") >= sample.count(","):
            return ";"
        return ","


def _profile_delimited(path: Path, suffix: str) -> dict[str, Any]:
    sample = _text_sample(path)
    delimiter = _detect_delimiter(sample, suffix)
    with path.open("r", encoding="utf-8-sig", errors="ignore", newline="") as f:
        reader = csv.reader(f, delimiter=delimiter)
        try:
            columns = next(reader)
        except StopIteration:
            return {
                "row_count": 0,
                "column_count": 0,
                "columns": [],
                "profile_status": "partial",
                "profile_warnings": [warning("empty_tabular_data", "No rows were found.")],
            }
        except csv.Error as exc:
            return {
                "row_count": 0,
                "column_count": 0,
                "columns": [],
                "profile_status": "partial",
                "profile_warnings": [
                    warning("csv_parse_failed", f"CSV header could not be parsed: {exc}.")
                ],
            }
        try:
            row_count = sum(1 for _ in reader)
        except csv.Error:
            row_count = 0

    columns = [str(col).strip() for col in columns]
    result: dict[str, Any] = {
        "row_count": int(row_count),
        "column_count": len(columns),
        "columns": columns,
    }
    if row_count == 0:
        result["profile_status"] = "partial"
        result["profile_warnings"] = [
            warning("empty_tabular_data", "Only the header row was found.")
        ]
    return result


def _profile_excel(path: Path) -> dict[str, Any]:
    try:
        with pd.ExcelFile(path) as xl:
            sheet = xl.sheet_names[0]
            header = pd.read_excel(xl, sheet_name=sheet, nrows=0)
            df = pd.read_excel(xl, sheet_name=sheet)
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"Excel profile failed: {type(exc).__name__}.")
            ],
        }
    columns = [str(col) for col in header.columns]
    return {
        "row_count": int(len(df)),
        "column_count": len(columns),
        "columns": columns,
    }


def infer_scalar_type(value: Any) -> str:
    if value is None:
        return "unknown"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int) and not isinstance(value, bool):
        return "integer"
    if isinstance(value, float):
        return "number"
    text = str(value).strip()
    if not text or text.lower() in {"na", "n/a", "null", "none", "-", "nan"}:
        return "unknown"
    lowered = text.lower()
    if lowered in {"true", "false", "sim", "nao", "não", "yes", "no"}:
        return "boolean"
    if re_fullmatch_int(text):
        return "integer"
    if re_fullmatch_number(text):
        return "number"
    if re_fullmatch_datetime(text):
        return "datetime"
    if re_fullmatch_date(text):
        return "date"
    return "string"


def re_fullmatch_int(text: str) -> bool:
    raw = text.replace(".", "").replace(" ", "") if text.count(".") > 1 else text
    if raw.startswith(("+", "-")):
        raw = raw[1:]
    return raw.isdigit() and "," not in text


def re_fullmatch_number(text: str) -> bool:
    candidate = text.strip().replace(" ", "")
    if candidate.count(",") == 1 and candidate.count(".") == 0:
        candidate = candidate.replace(",", ".")
    elif candidate.count(",") > 0 and candidate.count(".") > 0:
        if candidate.rfind(",") > candidate.rfind("."):
            candidate = candidate.replace(".", "").replace(",", ".")
        else:
            candidate = candidate.replace(",", "")
    try:
        float(candidate)
    except ValueError:
        return False
    return any(ch.isdigit() for ch in candidate)


def re_fullmatch_date(text: str) -> bool:
    import re

    return bool(
        re.fullmatch(r"\d{4}-\d{2}-\d{2}", text)
        or re.fullmatch(r"\d{2}/\d{2}/\d{4}", text)
        or re.fullmatch(r"\d{2}-\d{2}-\d{4}", text)
        or re.fullmatch(r"\d{4}/\d{2}/\d{2}", text)
    )


def re_fullmatch_datetime(text: str) -> bool:
    import re

    return bool(
        re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2})?(Z|[+-]\d{2}:?\d{2})?", text)
        or re.fullmatch(r"\d{2}/\d{2}/\d{4}[ T]\d{2}:\d{2}(:\d{2})?", text)
    )


def merge_inferred_types(types: list[str]) -> str:
    known = [item for item in types if item and item != "unknown"]
    if not known:
        return "unknown"
    unique = set(known)
    if unique <= {"integer"}:
        return "integer"
    if unique <= {"integer", "number"}:
        return "number"
    if unique <= {"date"}:
        return "date"
    if unique <= {"date", "datetime"}:
        return "datetime"
    if len(unique) == 1:
        return next(iter(unique))
    return "string"


def infer_column_types(columns: list[str], rows: list[list[Any]]) -> dict[str, str]:
    inferred: dict[str, str] = {}
    for index, name in enumerate(columns):
        observed = [
            infer_scalar_type(row[index] if index < len(row) else None) for row in rows
        ]
        inferred[name] = merge_inferred_types(observed)
    return inferred


def profile_delimited_sample(
    path: Path,
    suffix: str,
    *,
    sample_rows: int = SAMPLE_ROW_LIMIT,
    count_all_rows: bool = True,
) -> dict[str, Any]:
    sample = _text_sample(path)
    delimiter = _detect_delimiter(sample, suffix)
    rows: list[list[str]] = []
    with path.open("r", encoding="utf-8-sig", errors="ignore", newline="") as handle:
        reader = csv.reader(handle, delimiter=delimiter)
        try:
            header = next(reader)
        except StopIteration:
            return {
                "row_count": 0,
                "column_count": 0,
                "columns": [],
                "column_types": {},
                "profile_status": "partial",
                "profile_warnings": [warning("empty_tabular_data", "No rows were found.")],
            }
        except csv.Error as exc:
            return {
                "row_count": 0,
                "column_count": 0,
                "columns": [],
                "column_types": {},
                "profile_status": "partial",
                "profile_warnings": [
                    warning("csv_parse_failed", f"CSV header could not be parsed: {exc}.")
                ],
            }
        columns = [str(col).strip() for col in header]
        row_count = 0
        parse_warning = None
        try:
            for row in reader:
                row_count += 1
                if len(rows) < sample_rows:
                    rows.append(row)
                elif not count_all_rows:
                    break
        except csv.Error as exc:
            parse_warning = warning(
                "csv_parse_failed",
                f"CSV rows after the header could not be fully parsed: {exc}.",
            )
        if not count_all_rows and row_count >= sample_rows:
            # sampled files keep a lower-bound count from the bytes that were read
            pass
    result: dict[str, Any] = {
        "row_count": int(row_count),
        "column_count": len(columns),
        "columns": columns,
        "column_types": infer_column_types(columns, rows),
        "delimiter": delimiter,
    }
    if row_count == 0:
        result["profile_status"] = "partial"
        result["profile_warnings"] = [
            warning("empty_tabular_data", "Only the header row was found.")
        ]
    if parse_warning is not None:
        result["profile_status"] = "partial"
        warnings = list(result.get("profile_warnings") or [])
        warnings.append(parse_warning)
        result["profile_warnings"] = warnings
    if not count_all_rows:
        result["profile_status"] = result.get("profile_status", "partial")
        warnings = list(result.get("profile_warnings") or [])
        warnings.append(
            warning("sampled_large_file", "Column names and types were inferred from a file sample.")
        )
        result["profile_warnings"] = warnings
        result["sampled"] = True
    return result


def _excel_cell_filled(value: Any) -> bool:
    if value is None or (isinstance(value, float) and pd.isna(value)) or pd.isna(value):
        return False
    return str(value).strip() != ""


def _excel_header_index(raw: pd.DataFrame) -> int:
    best_idx = 0
    best_count = -1
    for idx, row in raw.iterrows():
        nonempty = sum(1 for value in row.tolist() if _excel_cell_filled(value))
        if nonempty > best_count:
            best_count = nonempty
            best_idx = int(idx)
        if nonempty >= 2:
            return int(idx)
    return best_idx


def _excel_columns_from_row(row: pd.Series) -> list[str]:
    columns: list[str] = []
    values = row.tolist()
    for index, value in enumerate(values):
        if not _excel_cell_filled(value):
            columns.append(f"column_{index + 1}")
        else:
            columns.append(str(value).strip())
    while columns and columns[-1].startswith("column_") and not _excel_cell_filled(values[len(columns) - 1]):
        columns.pop()
    return columns


def profile_excel_workbook(path: Path, *, sample_rows: int = SAMPLE_ROW_LIMIT) -> dict[str, Any]:
    try:
        with pd.ExcelFile(path) as xl:
            sheets: list[dict[str, Any]] = []
            for sheet in xl.sheet_names:
                preview = pd.read_excel(xl, sheet_name=sheet, header=None, nrows=25)
                header_idx = _excel_header_index(preview) if not preview.empty else 0
                columns = _excel_columns_from_row(preview.iloc[header_idx]) if not preview.empty else []
                sample = pd.read_excel(
                    xl,
                    sheet_name=sheet,
                    header=None,
                    skiprows=header_idx + 1,
                    nrows=sample_rows,
                )
                if columns:
                    sample = sample.iloc[:, : len(columns)]
                    sample.columns = columns
                rows = sample.fillna("").astype(str).values.tolist() if not sample.empty else []
                sheets.append(
                    {
                        "name": str(sheet),
                        "row_count": int(len(sample)),
                        "column_count": len(columns),
                        "columns": columns,
                        "column_types": infer_column_types(columns, rows),
                    }
                )
            # full row counts when the workbook is small enough to load
            if path.stat().st_size <= LARGE_FILE_SAMPLE_BYTES:
                for sheet_profile in sheets:
                    preview = pd.read_excel(xl, sheet_name=sheet_profile["name"], header=None)
                    header_idx = _excel_header_index(preview) if not preview.empty else 0
                    frame = preview.iloc[header_idx + 1 :]
                    sheet_profile["row_count"] = int(len(frame.dropna(how="all")))
                    columns = sheet_profile["columns"]
                    sample_frame = frame.iloc[:, : len(columns)] if columns else frame
                    sample_rows_values = (
                        sample_frame.fillna("").astype(str).head(SAMPLE_ROW_LIMIT).values.tolist()
                    )
                    sheet_profile["column_types"] = infer_column_types(columns, sample_rows_values)
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"Excel profile failed: {type(exc).__name__}.")
            ],
            "sheets": [],
        }
    first = sheets[0] if sheets else {}
    return {
        "sheet_count": len(sheets),
        "sheets": sheets,
        "row_count": first.get("row_count"),
        "column_count": first.get("column_count"),
        "columns": first.get("columns") or [],
        "column_types": first.get("column_types") or {},
    }


def _ods_filled_count(values: list[str]) -> int:
    return sum(1 for value in values if str(value).strip())


def _ods_header_index(rows: list[list[str]]) -> int:
    preview = rows[:25]
    for idx, values in enumerate(preview):
        filled = _ods_filled_count(values)
        next_filled = _ods_filled_count(preview[idx + 1]) if idx + 1 < len(preview) else 0
        if filled >= 2 and next_filled >= 2:
            return idx
    for idx, values in enumerate(preview):
        if _ods_filled_count(values) >= 2:
            return idx
    return 0


def _ods_columns_from_row(values: list[str]) -> list[str]:
    columns: list[str] = []
    for index, value in enumerate(values):
        text = str(value).strip()
        columns.append(text if text else f"column_{index + 1}")
    while columns and columns[-1].startswith("column_") and not str(values[len(columns) - 1]).strip():
        columns.pop()
    return columns


def profile_ods_workbook(path: Path) -> dict[str, Any]:
    try:
        with zipfile.ZipFile(path) as zf:
            xml_bytes = zf.read("content.xml")
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"ODS profile failed: {type(exc).__name__}.")
            ],
            "sheets": [],
        }
    import xml.etree.ElementTree as ET

    ns = {
        "office": "urn:oasis:names:tc:opendocument:xmlns:office:1.0",
        "table": "urn:oasis:names:tc:opendocument:xmlns:table:1.0",
        "text": "urn:oasis:names:tc:opendocument:xmlns:text:1.0",
    }
    root = ET.fromstring(xml_bytes)
    sheets: list[dict[str, Any]] = []
    for table in root.findall(".//table:table", ns):
        name = table.get("{urn:oasis:names:tc:opendocument:xmlns:table:1.0}name") or "sheet"
        rows = table.findall("table:table-row", ns)
        parsed_rows: list[list[str]] = []
        for row in rows[: SAMPLE_ROW_LIMIT + 25]:
            values: list[str] = []
            for cell in row.findall("table:table-cell", ns):
                repeat = int(
                    cell.get("{urn:oasis:names:tc:opendocument:xmlns:table:1.0}number-columns-repeated")
                    or "1"
                )
                texts = ["".join(node.itertext()) for node in cell.findall("text:p", ns)]
                value = " ".join(part for part in texts if part).strip()
                values.extend([value] * min(repeat, 64))
            parsed_rows.append(values)
        header_idx = _ods_header_index(parsed_rows)
        header_values = parsed_rows[header_idx] if parsed_rows else []
        columns = _ods_columns_from_row(header_values)
        sample_rows = parsed_rows[header_idx + 1 : header_idx + 1 + SAMPLE_ROW_LIMIT]
        sheets.append(
            {
                "name": str(name),
                "row_count": max(len(rows) - header_idx - 1, 0),
                "column_count": len(columns),
                "columns": columns,
                "column_types": infer_column_types(columns, sample_rows),
            }
        )
    first = sheets[0] if sheets else {}
    return {
        "sheet_count": len(sheets),
        "sheets": sheets,
        "row_count": first.get("row_count"),
        "column_count": first.get("column_count"),
        "columns": first.get("columns") or [],
        "column_types": first.get("column_types") or {},
    }


def profile_geojson_table(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"GeoJSON profile failed: {type(exc).__name__}.")
            ],
        }
    features: list[Any]
    if isinstance(data, dict) and data.get("type") == "FeatureCollection":
        features = list(data.get("features") or [])
    elif isinstance(data, dict) and data.get("type") == "Feature":
        features = [data]
    elif isinstance(data, list):
        features = data
    else:
        keys = sorted(str(k) for k in data.keys()) if isinstance(data, dict) else []
        return {
            "row_count": 1 if isinstance(data, dict) else 0,
            "column_count": len(keys),
            "columns": keys,
            "column_types": {key: "unknown" for key in keys},
        }
    columns: list[str] = []
    seen: set[str] = set()
    sample_rows: list[list[Any]] = []
    for feature in features[:SAMPLE_ROW_LIMIT]:
        props = {}
        if isinstance(feature, dict):
            raw_props = feature.get("properties")
            if isinstance(raw_props, dict):
                props = raw_props
            elif feature.get("type") != "Feature":
                props = {k: v for k, v in feature.items() if k != "geometry"}
        for key in props:
            name = str(key)
            if name not in seen:
                seen.add(name)
                columns.append(name)
        sample_rows.append([props.get(col) for col in columns])
    # second pass so later features can add columns
    if features:
        for feature in features[:SAMPLE_ROW_LIMIT]:
            props = feature.get("properties") if isinstance(feature, dict) else None
            if isinstance(props, dict):
                for key in props:
                    name = str(key)
                    if name not in seen:
                        seen.add(name)
                        columns.append(name)
        sample_rows = []
        for feature in features[:SAMPLE_ROW_LIMIT]:
            props = {}
            if isinstance(feature, dict) and isinstance(feature.get("properties"), dict):
                props = feature["properties"]
            sample_rows.append([props.get(col) for col in columns])
    return {
        "row_count": len(features),
        "column_count": len(columns),
        "columns": columns,
        "column_types": infer_column_types(columns, sample_rows),
    }


def profile_kml_attributes(path: Path) -> dict[str, Any]:
    import xml.etree.ElementTree as ET

    try:
        root = ET.parse(path).getroot()
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"KML profile failed: {type(exc).__name__}.")
            ],
        }

    def local(tag: str) -> str:
        return tag.rsplit("}", 1)[-1]

    columns: list[str] = []
    seen: set[str] = set()
    placemarks = [node for node in root.iter() if local(node.tag) == "Placemark"]
    sample_rows: list[list[Any]] = []
    for placemark in placemarks[:SAMPLE_ROW_LIMIT]:
        values: dict[str, Any] = {}
        for child in placemark:
            name = local(child.tag)
            if name in {"name", "description"}:
                values[name] = (child.text or "").strip()
        for node in placemark.iter():
            tag = local(node.tag)
            if tag == "SimpleData":
                key = node.get("name") or "SimpleData"
                values[str(key)] = (node.text or "").strip()
            elif tag == "Data":
                key = node.get("name") or "Data"
                value_node = next((c for c in node if local(c.tag) == "value"), None)
                values[str(key)] = ((value_node.text if value_node is not None else node.text) or "").strip()
        for key in values:
            if key not in seen:
                seen.add(key)
                columns.append(key)
        sample_rows.append([values.get(col) for col in columns])
    return {
        "row_count": len(placemarks),
        "column_count": len(columns),
        "columns": columns,
        "column_types": infer_column_types(columns, sample_rows),
    }


def profile_dbf_fields(path: Path) -> dict[str, Any]:
    try:
        raw = path.read_bytes()
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"DBF profile failed: {type(exc).__name__}.")
            ],
        }
    if len(raw) < 32:
        return {
            "profile_status": "partial",
            "profile_warnings": [warning("unsupported_format", "DBF header is truncated.")],
        }
    record_count = int.from_bytes(raw[4:8], "little")
    header_length = int.from_bytes(raw[8:10], "little")
    record_length = int.from_bytes(raw[10:12], "little")
    columns: list[str] = []
    types: dict[str, str] = {}
    offset = 32
    type_map = {
        "C": "string",
        "N": "number",
        "F": "number",
        "L": "boolean",
        "D": "date",
        "T": "datetime",
        "I": "integer",
        "B": "number",
        "Y": "number",
        "M": "string",
        "G": "string",
    }
    while offset + 32 <= min(len(raw), header_length) and raw[offset] != 0x0D:
        name = raw[offset : offset + 11].split(b"\x00", 1)[0].decode("latin-1", errors="ignore").strip()
        field_type = chr(raw[offset + 11]) if offset + 11 < len(raw) else "C"
        if name:
            columns.append(name)
            types[name] = type_map.get(field_type, "unknown")
        offset += 32
    sample_rows: list[list[Any]] = []
    data_start = header_length
    if record_length > 0 and columns:
        for index in range(min(record_count, SAMPLE_ROW_LIMIT)):
            start = data_start + index * record_length
            record = raw[start : start + record_length]
            if len(record) < record_length or record[:1] == b"*":
                continue
            cursor = 1
            row: list[Any] = []
            field_offset = 32
            for _name in columns:
                length = raw[field_offset + 16]
                value = record[cursor : cursor + length].decode("latin-1", errors="ignore").strip()
                row.append(value)
                cursor += length
                field_offset += 32
            sample_rows.append(row)
        inferred = infer_column_types(columns, sample_rows)
        for name, declared in types.items():
            if inferred.get(name) in {None, "unknown", "string"} and declared != "unknown":
                inferred[name] = declared
        types = inferred
    return {
        "row_count": int(record_count),
        "column_count": len(columns),
        "columns": columns,
        "column_types": types,
    }


def profile_html_table(path: Path) -> dict[str, Any]:
    try:
        from bs4 import BeautifulSoup

        soup = BeautifulSoup(path.read_text(encoding="utf-8", errors="ignore"), "html.parser")
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"HTML profile failed: {type(exc).__name__}.")
            ],
        }
    table = soup.find("table")
    if table is None:
        return {"row_count": 0, "column_count": 0, "columns": [], "column_types": {}}
    rows = table.find_all("tr")
    columns: list[str] = []
    sample_rows: list[list[str]] = []
    if rows:
        header_cells = rows[0].find_all(["th", "td"])
        columns = [cell.get_text(" ", strip=True) for cell in header_cells]
        for row in rows[1 : SAMPLE_ROW_LIMIT + 1]:
            sample_rows.append([cell.get_text(" ", strip=True) for cell in row.find_all(["th", "td"])])
    return {
        "row_count": max(len(rows) - 1, 0),
        "column_count": len(columns),
        "columns": columns,
        "column_types": infer_column_types(columns, sample_rows),
    }





def _profile_json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"JSON profile failed: {type(exc).__name__}.")
            ],
        }
    if isinstance(data, list):
        return {"row_count": len(data)}
    if isinstance(data, dict):
        return {"column_count": len(data.keys()), "columns": sorted(str(k) for k in data.keys())}
    return {}


def _profile_xml(path: Path) -> dict[str, Any]:
    try:
        import xml.etree.ElementTree as ET

        root = ET.parse(path).getroot()
        return {"columns": [root.tag], "column_count": 1}
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"XML profile failed: {type(exc).__name__}.")
            ],
        }


def _profile_archive_member(zf: zipfile.ZipFile, member: str, tmp_dir: Path) -> dict[str, Any]:
    suffix = Path(member).suffix.lower()
    out = tmp_dir / Path(member).name
    with zf.open(member) as src, out.open("wb") as dst:
        for chunk in iter(lambda: src.read(1024 * 1024), b""):
            if not chunk:
                continue
            dst.write(chunk)
    member_profile = _profile_path(out, filename=member)
    out.unlink(missing_ok=True)
    return {
        "filename": member,
        "size_bytes": zf.getinfo(member).file_size,
        "format": suffix.lstrip(".") or "unknown",
        "row_count": member_profile.get("row_count"),
        "column_count": member_profile.get("column_count"),
        "columns": member_profile.get("columns"),
        "profile_status": member_profile.get("profile_status", "ok"),
        "profile_warnings": member_profile.get("profile_warnings", []),
    }


def _profile_archive(path: Path, options: ProfileOptions) -> dict[str, Any]:
    warnings: list[dict[str, str]] = []
    try:
        with zipfile.ZipFile(path) as zf:
            infos = [info for info in zf.infolist() if not info.is_dir()]
            members = [info.filename for info in infos]
            tabular = [
                info.filename
                for info in infos
                if Path(info.filename).suffix.lower() in TABULAR_SUFFIXES | EXCEL_SUFFIXES
            ]
            selected = tabular[: options.max_archive_members]
            if len(tabular) > len(selected):
                warnings.append(
                    warning(
                        "archive_member_skipped",
                        "Some archive members were not profiled because of the configured limit.",
                    )
                )
            with tempfile.TemporaryDirectory() as tmp:
                tmp_dir = Path(tmp)
                member_profiles = [
                    _profile_archive_member(zf, member, tmp_dir) for member in selected
                ]
            row_count = sum(
                int(mp.get("row_count") or 0)
                for mp in member_profiles
                if mp.get("row_count") is not None
            )
            archive_profile = {
                "member_count": len(members),
                "members": members[: options.max_archive_members],
                "uncompressed_size_bytes": sum(info.file_size for info in infos),
                "tabular_members": member_profiles,
            }
            result: dict[str, Any] = {
                "archive_profile": archive_profile,
                "row_count": row_count if member_profiles else None,
            }
            if warnings:
                result["profile_status"] = "partial"
                result["profile_warnings"] = warnings
            return result
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"Archive profile failed: {type(exc).__name__}.")
            ],
        }


def _profile_path(path: Path, *, filename: str) -> dict[str, Any]:
    suffix = Path(filename).suffix.lower()
    if suffix in TABULAR_SUFFIXES:
        return _profile_delimited(path, suffix)
    if suffix in EXCEL_SUFFIXES:
        return _profile_excel(path)
    if suffix in JSON_SUFFIXES:
        return _profile_json(path)
    if suffix in XML_SUFFIXES:
        return _profile_xml(path)
    if suffix in PDF_SUFFIXES | GEOSPATIAL_SUFFIXES:
        return {}
    return {
        "profile_status": "skipped",
        "profile_warnings": [
            warning("unsupported_format", "No parser is available for this format.")
        ],
    }


def _looks_like_geojson(path: Path, filename: str) -> bool:
    suffix = Path(filename).suffix.lower()
    if suffix == ".geojson":
        return True
    if suffix != ".json":
        return False
    sample = _text_sample(path, size=4096)
    return '"FeatureCollection"' in sample or '"Feature"' in sample or '"coordinates"' in sample


def extract_schema_from_path(
    path: Path,
    *,
    filename: str,
    sampled: bool = False,
    max_archive_members: int = DETAIL_ARCHIVE_MEMBER_CAP,
) -> dict[str, Any]:
    suffix = Path(filename).suffix.lower()
    warnings: list[dict[str, str]] = []
    if suffix in TABULAR_SUFFIXES:
        profile = profile_delimited_sample(
            path,
            suffix,
            count_all_rows=not sampled,
        )
        tables = [_table_from_profile(Path(filename).name, profile)]
        return {
            "file_type": suffix.lstrip(".") or "csv",
            "shape": {
                "kind": "table",
                "row_count": profile.get("row_count"),
                "column_count": profile.get("column_count"),
            },
            "tables": tables,
            "profile_warnings": profile.get("profile_warnings") or [],
        }
    if suffix in EXCEL_SUFFIXES:
        magic = path.read_bytes()[:8]
        if not magic.startswith(b"PK") and not magic.startswith(b"\xd0\xcf\x11\xe0"):
            profile = profile_delimited_sample(path, ".csv", count_all_rows=not sampled)
            tables = [_table_from_profile(Path(filename).name, profile)]
            warnings = list(profile.get("profile_warnings") or [])
            warnings.append(
                warning(
                    "mislabeled_spreadsheet",
                    "File name is a spreadsheet, but the bytes are delimited text.",
                )
            )
            return {
                "file_type": "csv",
                "shape": {
                    "kind": "table",
                    "row_count": profile.get("row_count"),
                    "column_count": profile.get("column_count"),
                },
                "tables": tables,
                "profile_warnings": warnings,
            }
        profile = profile_excel_workbook(path)
        tables = [
            _table_from_profile(str(sheet.get("name") or "sheet"), sheet)
            for sheet in profile.get("sheets") or []
        ]
        return {
            "file_type": suffix.lstrip("."),
            "shape": {"kind": "workbook", "sheet_count": profile.get("sheet_count") or len(tables)},
            "tables": tables,
            "profile_warnings": profile.get("profile_warnings") or [],
        }
    if suffix == ".gz":
        inner_name = Path(filename).stem or "payload.csv"
        inner_suffix = Path(inner_name).suffix.lower() or ".csv"
        with tempfile.NamedTemporaryFile(prefix="forest-detail-gz-", suffix=inner_suffix, delete=False) as tmp:
            tmp_path = Path(tmp.name)
            written = 0
            with gzip.open(path, "rb") as src:
                while written < LARGE_FILE_SAMPLE_BYTES:
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    tmp.write(chunk)
                    written += len(chunk)
        try:
            extracted = extract_schema_from_path(
                tmp_path,
                filename=inner_name if Path(inner_name).suffix else f"{inner_name}.csv",
                sampled=True,
            )
        finally:
            tmp_path.unlink(missing_ok=True)
        extracted["file_type"] = "gz"
        extracted["shape"] = dict(extracted.get("shape") or {})
        extracted["shape"]["kind"] = extracted["shape"].get("kind") or "table"
        return extracted
    if suffix in ODS_SUFFIXES:
        profile = profile_ods_workbook(path)
        tables = [
            _table_from_profile(str(sheet.get("name") or "sheet"), sheet)
            for sheet in profile.get("sheets") or []
        ]
        return {
            "file_type": "ods",
            "shape": {"kind": "workbook", "sheet_count": profile.get("sheet_count") or len(tables)},
            "tables": tables,
            "profile_warnings": profile.get("profile_warnings") or [],
        }
    if suffix in ARCHIVE_SUFFIXES:
        return _extract_archive_schema(path, max_archive_members=max_archive_members)
    if suffix in KML_SUFFIXES:
        profile = profile_kml_attributes(path)
        return {
            "file_type": "kml",
            "shape": {
                "kind": "geospatial",
                "row_count": profile.get("row_count"),
                "column_count": profile.get("column_count"),
            },
            "tables": [_table_from_profile(Path(filename).name, profile)],
            "profile_warnings": profile.get("profile_warnings") or [],
        }
    if suffix in JSON_SUFFIXES:
        if _looks_like_geojson(path, filename):
            profile = profile_geojson_table(path)
            kind = "geospatial"
        else:
            profile = _profile_json_table(path)
            kind = "table"
        return {
            "file_type": suffix.lstrip("."),
            "shape": {
                "kind": kind,
                "row_count": profile.get("row_count"),
                "column_count": profile.get("column_count"),
            },
            "tables": [_table_from_profile(Path(filename).name, profile)],
            "profile_warnings": profile.get("profile_warnings") or [],
        }
    if suffix in SHAPEFILE_SUFFIXES:
        dbf_path = path if suffix == ".dbf" else path.with_suffix(".dbf")
        profile = profile_dbf_fields(dbf_path if dbf_path.exists() else path)
        return {
            "file_type": "shp" if suffix == ".shp" else "dbf",
            "shape": {
                "kind": "geospatial",
                "row_count": profile.get("row_count"),
                "column_count": profile.get("column_count"),
            },
            "tables": [_table_from_profile(Path(filename).stem, profile)],
            "profile_warnings": profile.get("profile_warnings") or [],
        }
    if suffix in HTML_SUFFIXES:
        profile = profile_html_table(path)
        tables = []
        if profile.get("columns"):
            tables = [_table_from_profile(Path(filename).name, profile)]
        return {
            "file_type": suffix.lstrip("."),
            "shape": {
                "kind": "table" if tables else "document",
                "row_count": profile.get("row_count"),
                "column_count": profile.get("column_count"),
            },
            "tables": tables,
            "profile_warnings": profile.get("profile_warnings") or [],
        }
    if suffix in PDF_SUFFIXES:
        return {
            "file_type": "pdf",
            "shape": {"kind": "document"},
            "tables": [],
            "profile_warnings": warnings,
        }
    if suffix in RASTER_SUFFIXES:
        return {
            "file_type": suffix.lstrip("."),
            "shape": {"kind": "geospatial"},
            "tables": [],
            "profile_warnings": warnings,
        }
    if suffix in XML_SUFFIXES:
        profile = _profile_xml(path)
        return {
            "file_type": "xml",
            "shape": {"kind": "document"},
            "tables": [],
            "profile_warnings": profile.get("profile_warnings") or [],
        }
    return {
        "file_type": suffix.lstrip(".") or "unknown",
        "shape": {"kind": "other"},
        "tables": [],
        "profile_warnings": [
            warning("unsupported_format", "No schema parser is available for this format.")
        ],
    }


def _table_from_profile(name: str, profile: dict[str, Any]) -> dict[str, Any]:
    columns = [str(col) for col in (profile.get("columns") or [])]
    types = profile.get("column_types") or {}
    return {
        "name": name,
        "row_count": profile.get("row_count"),
        "column_count": profile.get("column_count") if profile.get("column_count") is not None else len(columns),
        "columns": [
            {
                "name": col,
                "inferred_type": types.get(col) or "unknown",
            }
            for col in columns
        ],
    }


def _profile_json_table(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return {
            "profile_status": "partial",
            "profile_warnings": [
                warning("unsupported_format", f"JSON profile failed: {type(exc).__name__}.")
            ],
        }
    if isinstance(data, list):
        columns: list[str] = []
        seen: set[str] = set()
        rows: list[list[Any]] = []
        for item in data[:SAMPLE_ROW_LIMIT]:
            if isinstance(item, dict):
                for key in item:
                    name = str(key)
                    if name not in seen:
                        seen.add(name)
                        columns.append(name)
        for item in data[:SAMPLE_ROW_LIMIT]:
            if isinstance(item, dict):
                rows.append([item.get(col) for col in columns])
        return {
            "row_count": len(data),
            "column_count": len(columns),
            "columns": columns,
            "column_types": infer_column_types(columns, rows),
        }
    if isinstance(data, dict):
        columns = [str(k) for k in data.keys()]
        return {
            "row_count": 1,
            "column_count": len(columns),
            "columns": columns,
            "column_types": infer_column_types(columns, [[data.get(col) for col in columns]]),
        }
    return {"row_count": 0, "column_count": 0, "columns": [], "column_types": {}}


def _extract_archive_schema(path: Path, *, max_archive_members: int) -> dict[str, Any]:
    warnings: list[dict[str, str]] = []
    try:
        with zipfile.ZipFile(path) as zf:
            infos = [info for info in zf.infolist() if not info.is_dir()]
            members = [info.filename for info in infos]
            interesting_suffixes = (
                TABULAR_SUFFIXES
                | EXCEL_SUFFIXES
                | ODS_SUFFIXES
                | JSON_SUFFIXES
                | KML_SUFFIXES
                | SHAPEFILE_SUFFIXES
                | HTML_SUFFIXES
            )
            selected = [
                info.filename
                for info in infos
                if Path(info.filename).suffix.lower() in interesting_suffixes
            ]
            # shapefile attributes live in the .dbf sidecar
            dbf_members = [name for name in selected if Path(name).suffix.lower() == ".dbf"]
            shp_members = [name for name in selected if Path(name).suffix.lower() == ".shp"]
            if dbf_members:
                selected = [name for name in selected if Path(name).suffix.lower() != ".shp"]
            if len(selected) > max_archive_members:
                warnings.append(
                    warning(
                        "archive_member_skipped",
                        "Some archive members were not profiled because of the configured limit.",
                    )
                )
                selected = selected[:max_archive_members]
            tables: list[dict[str, Any]] = []
            with tempfile.TemporaryDirectory() as tmp:
                tmp_dir = Path(tmp)
                extracted: dict[str, Path] = {}
                for member in selected:
                    out = tmp_dir / Path(member).name
                    # keep unique names when archives repeat basenames
                    if out.exists():
                        out = tmp_dir / f"{len(extracted)}_{Path(member).name}"
                    with zf.open(member) as src, out.open("wb") as dst:
                        for chunk in iter(lambda: src.read(1024 * 1024), b""):
                            if not chunk:
                                continue
                            dst.write(chunk)
                    extracted[member] = out
                    member_schema = extract_schema_from_path(out, filename=member)
                    for table in member_schema.get("tables") or []:
                        table = dict(table)
                        table["name"] = member
                        tables.append(table)
                    warnings.extend(member_schema.get("profile_warnings") or [])
                if shp_members and not dbf_members:
                    warnings.append(
                        warning(
                            "shapefile_attributes_missing",
                            "Shapefile members were found without a .dbf attribute table.",
                        )
                    )
            kinds = {Path(name).suffix.lower() for name in members}
            shape_kind = "archive"
            if kinds & {".shp", ".dbf", ".kml", ".geojson"} and not (
                kinds & (TABULAR_SUFFIXES | EXCEL_SUFFIXES)
            ):
                shape_kind = "archive"
            return {
                "file_type": "zip",
                "shape": {"kind": shape_kind, "member_count": len(members)},
                "tables": tables,
                "members": members,
                "profile_warnings": warnings,
            }
    except Exception as exc:
        return {
            "file_type": "zip",
            "shape": {"kind": "archive"},
            "tables": [],
            "profile_warnings": [
                warning("unsupported_format", f"Archive profile failed: {type(exc).__name__}.")
            ],
        }


def profile_downloaded_file(
    path: Path,
    *,
    source_url: str,
    filename: str | None = None,
    content_type: str | None = None,
    last_modified: str | None = None,
    options: ProfileOptions | None = None,
) -> dict[str, Any]:
    opts = options or ProfileOptions()
    name = filename or path.name or filename_from_url(source_url)
    size_bytes, sha256 = _hash_file(path)
    result: dict[str, Any] = {
        "size_bytes": size_bytes,
        "sha256": sha256,
        "content_type": content_type,
        "format": _format_from_filename(name),
        "last_modified": last_modified,
        "profiled_at": now_iso(),
        "profile_status": "ok",
        "profile_warnings": [],
    }
    if Path(name).suffix.lower() in ARCHIVE_SUFFIXES:
        file_profile = _profile_archive(path, opts)
    else:
        file_profile = _profile_path(path, filename=name)
    result.update({k: v for k, v in file_profile.items() if v is not None})
    if "profile_status" not in file_profile:
        result["profile_status"] = "ok"
    if "profile_warnings" not in file_profile:
        result["profile_warnings"] = []
    return result


def _profile_response_body(
    response: Any,
    *,
    source_url: str,
    filename: str,
    options: ProfileOptions,
    logger: Any = None,
) -> dict[str, Any]:
    tmp_path: Path | None = None
    try:
        content_type = response.headers.get("Content-Type")
        last_modified = response.headers.get("Last-Modified")
        with tempfile.NamedTemporaryFile(
            prefix="forest-profile-",
            suffix=Path(filename).suffix,
            delete=False,
        ) as tmp:
            tmp_path = Path(tmp.name)
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if not chunk:
                    continue
                tmp.write(chunk)
        profile = profile_downloaded_file(
            tmp_path,
            source_url=source_url,
            filename=filename,
            content_type=content_type,
            last_modified=last_modified,
            options=options,
        )
        if logger:
            logger.info(
                "Profile result: %s bytes=%s status=%s",
                source_url,
                profile.get("size_bytes"),
                profile.get("profile_status"),
            )
        return profile
    finally:
        if tmp_path and not options.keep_local:
            tmp_path.unlink(missing_ok=True)


def profile_source_url(
    source_url: str,
    *,
    filename: str | None = None,
    logger: Any = None,
    options: ProfileOptions | None = None,
    freshness_signal: FreshnessSignal | None = None,
) -> dict[str, Any]:
    cached = _profile_cache_hit(source_url)
    opts = options or ProfileOptions()
    name = filename or filename_from_url(source_url)

    if cached is not None and freshness_signal is not None:
        if _source_signal_allows_cache(cached, freshness_signal):
            if logger:
                logger.info(
                    "Profile cache fresh: %s method=%s raw=%s",
                    source_url,
                    freshness_signal.method,
                    freshness_signal.raw_label,
                )
            return cached
        if logger:
            logger.info(
                "Profile cache stale: %s method=%s raw=%s",
                source_url,
                freshness_signal.method,
                freshness_signal.raw_label,
            )

    headers: dict[str, str] = {}
    if cached is not None and freshness_signal is None:
        last_modified = cached.get("last_modified")
        if isinstance(last_modified, str) and last_modified.strip():
            headers["If-Modified-Since"] = last_modified.strip()

    try:
        if logger:
            logger.info("Profiling source URL: %s", source_url)
        with requests.get(
            source_url,
            stream=True,
            timeout=opts.timeout_s,
            headers=headers or None,
        ) as response:
            if cached is not None and freshness_signal is None:
                if getattr(response, "status_code", None) == 304:
                    if logger:
                        logger.info("Profile cache fresh by HTTP 304: %s", source_url)
                    return cached
                if _http_headers_allow_cache(cached, response.headers):
                    if logger:
                        logger.info("Profile cache fresh by HTTP headers: %s", source_url)
                    return cached
            response.raise_for_status()
            return _profile_response_body(
                response,
                source_url=source_url,
                filename=name,
                options=opts,
                logger=logger,
            )
    except AssertionError:
        raise
    except Exception as exc:
        if logger:
            logger.warning("Profile failed for %s: %s", source_url, exc)
        return {
            "profiled_at": now_iso(),
            "profile_status": "failed",
            "profile_warnings": [
                warning("download_timeout", f"Profiling failed: {type(exc).__name__}.")
            ],
        }


def profiled_item(
    *,
    source_url: str,
    filename: str | None = None,
    period: str = "current",
    title: str | None = None,
    kind: str = "data",
    release_time: str | None = None,
    logger: Any = None,
    options: ProfileOptions | None = None,
    freshness_signal: FreshnessSignal | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    name = filename or filename_from_url(source_url)
    item: dict[str, Any] = {
        "kind": kind,
        "period": period,
        "filename": name,
        "source_url": source_url,
    }
    if title:
        item["title"] = title
    if release_time:
        item["release_time"] = release_time
    if extra:
        item.update(extra)
    item.update(
        profile_source_url(
            source_url=source_url,
            filename=name,
            logger=logger,
            options=options,
            freshness_signal=freshness_signal,
        )
    )
    return item
