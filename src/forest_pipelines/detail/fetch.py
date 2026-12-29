from __future__ import annotations

import socket
import ssl
import subprocess
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import requests
from requests.exceptions import SSLError

from forest_pipelines.datasets.url_catalog.http import BROWSER_HEADERS, USER_AGENT

BNDES_HOSTS = {"dadosabertos.bndes.gov.br"}
FUNAI_HOSTS = {"geoserver.funai.gov.br", "www.gov.br"}
RETRY_STATUSES = {429, 500, 502, 503, 504}
DEFAULT_TIMEOUT_S = 120
SAMPLE_BYTES = 8 * 1024 * 1024
FULL_DOWNLOAD_LIMIT = 80 * 1024 * 1024
HARD_DOWNLOAD_LIMIT = 280 * 1024 * 1024
ARCHIVE_LIKE_SUFFIXES = {".zip", ".xlsx", ".xls", ".ods", ".kmz"}


@dataclass
class FetchOutcome:
    download_status: str
    path: Path | None = None
    content_type: str | None = None
    size_bytes: int | None = None
    sampled: bool = False
    reason: str | None = None
    vm_tls_failure: bool = False
    http_status: int | None = None
    final_url: str | None = None
    headers: dict[str, str] = field(default_factory=dict)
    used_alternate_path: bool = False
    relaxed_tls: bool = False


def host_of(url: str) -> str:
    return urlparse(url).netloc.lower().split(":")[0]


def is_bndes_url(url: str) -> bool:
    host = host_of(url)
    return host in BNDES_HOSTS or host.endswith(".bndes.gov.br")


def is_funai_url(url: str) -> bool:
    host = host_of(url)
    return host in FUNAI_HOSTS or host.endswith(".funai.gov.br")


def is_tls_failure(exc: BaseException) -> bool:
    if isinstance(exc, (SSLError, ssl.SSLError, ssl.CertificateError)):
        return True
    text = f"{type(exc).__name__} {exc}".lower()
    needles = (
        "ssl",
        "tls",
        "certificate",
        "unexpected_eof",
        "eof occurred",
        "handshake",
        "wrong version number",
    )
    return any(needle in text for needle in needles)


def is_dns_failure(exc: BaseException) -> bool:
    if isinstance(exc, socket.gaierror):
        return True
    text = f"{type(exc).__name__} {exc}".lower()
    return "name or service not known" in text or "nodename nor servname" in text or "dns" in text


def classify_bndes_failure(
    *,
    vm_error: BaseException | None,
    alternate_error: BaseException | None = None,
    alternate_http_status: int | None = None,
    alternate_ok: bool = False,
) -> dict[str, Any]:
    """Classify a BNDES fetch after the VM path failed.

    A TLS failure on this VM is unreachable_from_vm unless an alternate path
    proves a real HTTP or DNS failure.
    """
    if alternate_ok:
        return {
            "download_status": "ok",
            "vm_tls_failure": bool(vm_error and is_tls_failure(vm_error)),
            "reason": None,
        }
    if alternate_http_status is not None and alternate_http_status >= 400:
        return {
            "download_status": "failed",
            "vm_tls_failure": bool(vm_error and is_tls_failure(vm_error)),
            "reason": f"http_{alternate_http_status}",
        }
    if alternate_error is not None and is_dns_failure(alternate_error):
        return {
            "download_status": "failed",
            "vm_tls_failure": bool(vm_error and is_tls_failure(vm_error)),
            "reason": "dns_failure",
        }
    if alternate_error is not None and not is_tls_failure(alternate_error):
        # alternate reached a non-TLS error; treat as a real fetch failure
        status = getattr(getattr(alternate_error, "response", None), "status_code", None)
        if isinstance(status, int) and status >= 400:
            return {
                "download_status": "failed",
                "vm_tls_failure": bool(vm_error and is_tls_failure(vm_error)),
                "reason": f"http_{status}",
            }
    if vm_error is not None and is_tls_failure(vm_error):
        return {
            "download_status": "unreachable_from_vm",
            "vm_tls_failure": True,
            "reason": "vm_tls_failure",
        }
    return {
        "download_status": "failed",
        "vm_tls_failure": False,
        "reason": type(vm_error).__name__ if vm_error else "download_failed",
    }


def _request(
    method: str,
    url: str,
    *,
    timeout: int,
    verify: bool,
    stream: bool = False,
    headers: dict[str, str] | None = None,
) -> requests.Response:
    merged = dict(BROWSER_HEADERS)
    merged["Accept"] = "*/*"
    if headers:
        merged.update(headers)
    last_error: Exception | None = None
    last_response: requests.Response | None = None
    for attempt in range(2):
        try:
            response = requests.request(
                method,
                url,
                timeout=timeout,
                verify=verify,
                stream=stream,
                headers=merged,
                allow_redirects=True,
            )
        except requests.RequestException as exc:
            last_error = exc
            continue
        if response.status_code not in RETRY_STATUSES or attempt == 1:
            return response
        last_response = response
        response.close()
    if last_response is not None:
        return last_response
    assert last_error is not None
    raise last_error


def _header_map(response: requests.Response) -> dict[str, str]:
    return {str(k): str(v) for k, v in response.headers.items()}


def _content_length(headers: Any) -> int | None:
    value = headers.get("Content-Length") if headers else None
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def plone_download_url(url: str) -> str | None:
    parsed = urlparse(url)
    path = parsed.path or ""
    if "/@@download/" in path:
        return None
    if path.endswith("/view"):
        path = path[: -len("/view")]
    suffix = Path(path).suffix.lower()
    if suffix not in {
        ".ods",
        ".xls",
        ".xlsx",
        ".csv",
        ".zip",
        ".pdf",
        ".json",
        ".xml",
        ".kml",
    }:
        return None
    rebuilt = parsed._replace(path=path.rstrip("/") + "/@@download/file")
    return rebuilt.geturl()


def _looks_like_html_file(path: Path) -> bool:
    head = path.read_bytes()[:64].lstrip().lower()
    return head.startswith(b"<!doctype html") or head.startswith(b"<html")


def _outcome_from_response(response: requests.Response) -> FetchOutcome:
    status = response.status_code
    outcome = FetchOutcome(
        download_status="ok" if status < 400 else "failed",
        content_type=response.headers.get("Content-Type"),
        size_bytes=_content_length(response.headers),
        http_status=status,
        final_url=str(response.url),
        headers=_header_map(response),
        reason=None if status < 400 else f"http_{status}",
    )
    if status == 206:
        content_range = str(response.headers.get("Content-Range") or "")
        if "/" in content_range:
            total = content_range.rsplit("/", 1)[-1].strip()
            if total.isdigit():
                outcome.size_bytes = int(total)
    return outcome


def probe_url(
    url: str,
    *,
    timeout: int = 20,
    verify: bool = True,
) -> FetchOutcome:
    response = None
    try:
        try:
            response = _request("HEAD", url, timeout=timeout, verify=verify)
            if response.status_code >= 400:
                response.close()
                response = None
                raise requests.HTTPError(f"http_{response}")
        except Exception:
            if response is not None:
                response.close()
                response = None
            response = _request(
                "GET",
                url,
                timeout=timeout,
                verify=verify,
                stream=True,
                headers={"Range": "bytes=0-511"},
            )
        outcome = _outcome_from_response(response)
        if response.status_code < 400:
            # consume a small prefix so streamed connections close cleanly
            next(response.iter_content(chunk_size=512), b"")
        return outcome
    except Exception as exc:
        if is_bndes_url(url) or (is_funai_url(url) and verify and is_tls_failure(exc)):
            return _outcome_from_exception(url, exc, verify=verify)
        if is_tls_failure(exc):
            curl = _curl_headers(url)
            if curl.get("ok") or curl.get("http_status"):
                status = curl.get("http_status")
                return FetchOutcome(
                    download_status="ok" if curl.get("ok") else "failed",
                    content_type=curl.get("content_type"),
                    size_bytes=curl.get("size_bytes"),
                    http_status=status,
                    reason=None if curl.get("ok") else f"http_{status}",
                    used_alternate_path=True,
                )
        return _outcome_from_exception(url, exc, verify=verify)
    finally:
        if response is not None:
            response.close()


def _outcome_from_exception(url: str, exc: BaseException, *, verify: bool) -> FetchOutcome:
    if is_funai_url(url) and verify and is_tls_failure(exc):
        retry = probe_url(url, verify=False)
        retry.relaxed_tls = True
        return retry
    if is_bndes_url(url) and is_tls_failure(exc):
        alternate = _alternate_probe(url)
        classified = classify_bndes_failure(
            vm_error=exc,
            alternate_error=alternate.get("error"),
            alternate_http_status=alternate.get("http_status"),
            alternate_ok=bool(alternate.get("ok")),
        )
        return FetchOutcome(
            download_status=classified["download_status"],
            content_type=alternate.get("content_type"),
            size_bytes=alternate.get("size_bytes"),
            reason=classified["reason"],
            vm_tls_failure=classified["vm_tls_failure"],
            http_status=alternate.get("http_status"),
            used_alternate_path=True,
        )
    reason = "dns_failure" if is_dns_failure(exc) else f"{type(exc).__name__}"
    return FetchOutcome(download_status="failed", reason=reason)


def _alternate_probe(url: str) -> dict[str, Any]:
    curl = _curl_headers(url)
    if curl.get("ok") or curl.get("http_status"):
        return curl
    try:
        response = requests.get(
            url,
            timeout=45,
            headers={"User-Agent": USER_AGENT, "Accept": "*/*"},
            stream=True,
        )
        status = response.status_code
        result = {
            "ok": status < 400,
            "http_status": status,
            "content_type": response.headers.get("Content-Type"),
            "size_bytes": _content_length(response.headers),
            "error": None,
        }
        response.close()
        return result
    except Exception as exc:
        return {"ok": False, "http_status": None, "error": curl.get("error") or exc}


def _curl_headers(url: str) -> dict[str, Any]:
    try:
        proc = subprocess.run(
            [
                "curl",
                "-sSIL",
                "--max-time",
                "30",
                "-A",
                USER_AGENT,
                url,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
    except Exception as exc:
        return {"ok": False, "error": exc}
    if proc.returncode != 0:
        err_text = (proc.stderr or proc.stdout or "").strip() or f"curl_exit_{proc.returncode}"
        error: BaseException
        if proc.returncode in {35, 51, 53, 54, 58, 59, 60, 77, 80, 82, 83, 90, 91}:
            error = ssl.SSLError(err_text)
        elif proc.returncode in {6, 7}:
            error = socket.gaierror(err_text)
        else:
            error = RuntimeError(err_text)
        return {"ok": False, "http_status": None, "error": error}
    status = None
    content_type = None
    size_bytes = None
    for line in proc.stdout.splitlines():
        lower = line.lower()
        if line.upper().startswith("HTTP/"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                status = int(parts[1])
        elif lower.startswith("content-type:"):
            content_type = line.split(":", 1)[1].strip()
        elif lower.startswith("content-length:"):
            raw = line.split(":", 1)[1].strip()
            if raw.isdigit():
                size_bytes = int(raw)
    return {
        "ok": bool(status is not None and status < 400),
        "http_status": status,
        "content_type": content_type,
        "size_bytes": size_bytes,
        "error": None,
    }


def _is_transient_failure(outcome: FetchOutcome) -> bool:
    reason = str(outcome.reason or "")
    needles = ("IncompleteRead", "ChunkedEncodingError", "SSLError", "Connection broken", "timed out")
    return outcome.download_status != "ok" and any(needle.lower() in reason.lower() for needle in needles)


def download_to_temp(
    url: str,
    dest_dir: Path,
    *,
    filename: str,
    timeout: int = DEFAULT_TIMEOUT_S,
    verify: bool = True,
    sample_if_larger_than: int = FULL_DOWNLOAD_LIMIT,
) -> FetchOutcome:
    last: FetchOutcome | None = None
    for attempt in range(2):
        outcome = _download_to_temp_once(
            url,
            dest_dir,
            filename=filename,
            timeout=timeout,
            verify=verify,
            sample_if_larger_than=sample_if_larger_than,
        )
        if outcome.download_status == "ok" or not _is_transient_failure(outcome):
            return outcome
        last = outcome
        if outcome.path is not None:
            delete_temp_file(outcome.path)
    return last or FetchOutcome(download_status="failed", reason="download_failed")


def _download_to_temp_once(
    url: str,
    dest_dir: Path,
    *,
    filename: str,
    timeout: int = DEFAULT_TIMEOUT_S,
    verify: bool = True,
    sample_if_larger_than: int = FULL_DOWNLOAD_LIMIT,
) -> FetchOutcome:
    dest_dir.mkdir(parents=True, exist_ok=True)
    suffix = Path(filename).suffix or ".bin"
    tmp_path: Path | None = None
    try:
        probe = probe_url(url, timeout=min(timeout, 20), verify=verify)
        if probe.download_status != "ok":
            return probe
        size = probe.size_bytes
        suffix_l = Path(filename).suffix.lower()
        archive_like = suffix_l in ARCHIVE_LIKE_SUFFIXES
        sampled = bool(
            (not archive_like) and size is not None and size > sample_if_larger_than
        )
        range_header = None
        if sampled:
            range_header = {"Range": f"bytes=0-{SAMPLE_BYTES - 1}"}
        elif size is not None and size > HARD_DOWNLOAD_LIMIT:
            sampled = True
            range_header = {"Range": f"bytes=0-{SAMPLE_BYTES - 1}"}

        response = _request(
            "GET",
            url,
            timeout=timeout,
            verify=verify if not probe.relaxed_tls else False,
            stream=True,
            headers=range_header,
        )
        if response.status_code >= 400:
            status = response.status_code
            response.close()
            return FetchOutcome(
                download_status="failed",
                reason=f"http_{status}",
                http_status=status,
                content_type=probe.content_type,
                size_bytes=size,
            )
        with tempfile.NamedTemporaryFile(
            prefix="forest-detail-",
            suffix=suffix,
            delete=False,
            dir=dest_dir,
        ) as tmp:
            tmp_path = Path(tmp.name)
            written = 0
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if not chunk:
                    continue
                tmp.write(chunk)
                written += len(chunk)
                if sampled and written >= SAMPLE_BYTES:
                    break
                if written >= HARD_DOWNLOAD_LIMIT:
                    sampled = True
                    break
        response.close()
        if tmp_path is not None and _looks_like_html_file(tmp_path):
            alternate_url = plone_download_url(url) or plone_download_url(str(response.url))
            if alternate_url and alternate_url != url:
                tmp_path.unlink(missing_ok=True)
                tmp_path = None
                alternate = download_to_temp(
                    alternate_url,
                    dest_dir,
                    filename=filename,
                    timeout=timeout,
                    verify=verify if not probe.relaxed_tls else False,
                    sample_if_larger_than=sample_if_larger_than,
                )
                if alternate.download_status == "ok":
                    alternate.used_alternate_path = True
                    alternate.relaxed_tls = probe.relaxed_tls or alternate.relaxed_tls
                return alternate
        return FetchOutcome(
            download_status="ok",
            path=tmp_path,
            content_type=response.headers.get("Content-Type") or probe.content_type,
            size_bytes=size if size is not None else written,
            sampled=sampled,
            http_status=response.status_code,
            final_url=str(response.url),
            headers=_header_map(response),
            relaxed_tls=probe.relaxed_tls,
            used_alternate_path=probe.used_alternate_path,
        )
    except Exception as exc:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        if is_funai_url(url) and verify and is_tls_failure(exc):
            retry = download_to_temp(
                url,
                dest_dir,
                filename=filename,
                timeout=timeout,
                verify=False,
                sample_if_larger_than=sample_if_larger_than,
            )
            retry.relaxed_tls = True
            return retry
        if is_bndes_url(url) and is_tls_failure(exc):
            alternate = _alternate_download(
                url,
                dest_dir,
                filename=filename,
                timeout=timeout,
                sample_if_larger_than=sample_if_larger_than,
            )
            if alternate.download_status == "ok":
                alternate.used_alternate_path = True
                alternate.vm_tls_failure = True
                return alternate
            classified = classify_bndes_failure(
                vm_error=exc,
                alternate_error=RuntimeError(alternate.reason or "alternate_failed")
                if alternate.download_status != "ok"
                else None,
                alternate_http_status=alternate.http_status,
                alternate_ok=False,
            )
            # if alternate proved HTTP failure, keep failed
            if alternate.http_status and alternate.http_status >= 400:
                classified = classify_bndes_failure(
                    vm_error=exc,
                    alternate_http_status=alternate.http_status,
                )
            elif alternate.reason == "dns_failure":
                classified = classify_bndes_failure(
                    vm_error=exc,
                    alternate_error=socket.gaierror(alternate.reason),
                )
            return FetchOutcome(
                download_status=classified["download_status"],
                reason=classified["reason"] or alternate.reason,
                vm_tls_failure=classified["vm_tls_failure"],
                http_status=alternate.http_status,
                used_alternate_path=True,
                content_type=alternate.content_type,
                size_bytes=alternate.size_bytes,
            )
        return FetchOutcome(
            download_status="failed",
            reason="dns_failure" if is_dns_failure(exc) else f"{type(exc).__name__}: {exc}",
        )


def _alternate_download(
    url: str,
    dest_dir: Path,
    *,
    filename: str,
    timeout: int,
    sample_if_larger_than: int,
) -> FetchOutcome:
    suffix = Path(filename).suffix or ".bin"
    dest_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        prefix="forest-detail-alt-",
        suffix=suffix,
        delete=False,
        dir=dest_dir,
    ) as tmp:
        tmp_path = Path(tmp.name)
    curl = _curl_download(url, tmp_path, timeout=timeout, max_bytes=sample_if_larger_than)
    if curl.download_status == "ok":
        return curl
    tmp_path.unlink(missing_ok=True)
    try:
        response = requests.get(
            url,
            timeout=timeout,
            headers={"User-Agent": USER_AGENT, "Accept": "*/*"},
            stream=True,
        )
        if response.status_code >= 400:
            status = response.status_code
            response.close()
            return FetchOutcome(
                download_status="failed",
                reason=f"http_{status}",
                http_status=status,
                used_alternate_path=True,
            )
        suffix = Path(filename).suffix or ".bin"
        with tempfile.NamedTemporaryFile(
            prefix="forest-detail-alt-",
            suffix=suffix,
            delete=False,
            dir=dest_dir,
        ) as tmp:
            alt_path = Path(tmp.name)
            written = 0
            sampled = False
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if not chunk:
                    continue
                tmp.write(chunk)
                written += len(chunk)
                if written >= HARD_DOWNLOAD_LIMIT:
                    sampled = True
                    break
        response.close()
        return FetchOutcome(
            download_status="ok",
            path=alt_path,
            size_bytes=written,
            sampled=sampled,
            http_status=response.status_code,
            content_type=response.headers.get("Content-Type"),
            used_alternate_path=True,
        )
    except Exception as exc:
        return FetchOutcome(
            download_status="failed",
            reason="dns_failure" if is_dns_failure(exc) else str(exc),
            used_alternate_path=True,
            vm_tls_failure=is_tls_failure(exc),
        )


def _curl_download(
    url: str,
    dest: Path,
    *,
    timeout: int,
    max_bytes: int,
) -> FetchOutcome:
    headers_info = _curl_headers(url)
    size = headers_info.get("size_bytes")
    sampled = bool(isinstance(size, int) and size > max_bytes)
    cmd = [
        "curl",
        "-sSL",
        "--max-time",
        str(timeout),
        "-A",
        USER_AGENT,
        "-o",
        str(dest),
        "-w",
        "%{http_code}",
        url,
    ]
    if sampled:
        cmd[1:1] = ["-r", f"0-{SAMPLE_BYTES - 1}"]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    except Exception as exc:
        dest.unlink(missing_ok=True)
        return FetchOutcome(download_status="failed", reason=str(exc), used_alternate_path=True)
    status = int(proc.stdout.strip()) if proc.stdout.strip().isdigit() else None
    if proc.returncode != 0 or (status is not None and status >= 400):
        dest.unlink(missing_ok=True)
        reason = f"http_{status}" if status and status >= 400 else f"curl_exit_{proc.returncode}"
        if proc.returncode in {35, 60}:
            reason = "vm_tls_failure"
        return FetchOutcome(
            download_status="failed",
            reason=reason,
            http_status=status,
            used_alternate_path=True,
            vm_tls_failure=proc.returncode in {35, 60},
        )
    return FetchOutcome(
        download_status="ok",
        path=dest,
        size_bytes=size if isinstance(size, int) else dest.stat().st_size,
        sampled=sampled,
        http_status=status,
        content_type=headers_info.get("content_type"),
        used_alternate_path=True,
    )


def delete_temp_file(path: Path | None) -> None:
    if path is None:
        return
    path.unlink(missing_ok=True)
