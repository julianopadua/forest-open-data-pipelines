from __future__ import annotations

import time
from typing import Any
from urllib.parse import urlparse

import requests

RETRY_STATUSES = {404, 429, 500, 502, 503, 504}

#alguns portais oficiais devolvem 404 ao UA de automacao e 200 ao UA de navegador
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)
BROWSER_HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "application/json,text/html,application/xhtml+xml,*/*",
}


class SourceHttpError(RuntimeError):
    pass


def netloc_key(netloc: str) -> str:
    host = netloc.lower()
    return host[4:] if host.startswith("www.") else host


def host_allowed(url: str, allowed_hosts: set[str]) -> bool:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        return False
    return netloc_key(parsed.netloc) in {netloc_key(host) for host in allowed_hosts}


def request(
    method: str,
    url: str,
    *,
    timeout: int = 60,
    verify: bool = True,
    stream: bool = False,
    headers: dict[str, str] | None = None,
) -> requests.Response:
    merged = dict(BROWSER_HEADERS)
    if headers:
        merged.update(headers)
    last_response: requests.Response | None = None
    last_error: Exception | None = None
    for attempt in range(3):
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
            time.sleep(1 + attempt)
            continue
        if response.status_code not in RETRY_STATUSES or attempt == 2:
            return response
        last_response = response
        response.close()
        time.sleep(1 + attempt)
    if last_response is not None:
        return last_response
    assert last_error is not None
    raise last_error


def get_json(url: str, *, timeout: int = 60, verify: bool = True) -> Any:
    response = request("GET", url, timeout=timeout, verify=verify)
    response.raise_for_status()
    return response.json()


def get_text(url: str, *, timeout: int = 60, verify: bool = True) -> str:
    response = request("GET", url, timeout=timeout, verify=verify)
    response.raise_for_status()
    return response.text


def head_metadata(url: str, *, timeout: int = 45, verify: bool = True) -> dict[str, Any]:
    #alguns hosts oficiais recusam head; o get em stream confirma o arquivo
    try:
        response = request("HEAD", url, timeout=timeout, verify=verify)
        if response.status_code >= 400:
            response.close()
            #range evita baixar arquivos de centenas de MB so para confirmar a URL
            response = request(
                "GET",
                url,
                timeout=timeout,
                verify=verify,
                stream=True,
                headers={"Range": "bytes=0-511"},
            )
        response.raise_for_status()
        size = _response_size_bytes(response)
        meta = {
            "status_code": response.status_code,
            "content_type": response.headers.get("Content-Type"),
            "size_bytes": size,
            "final_url": str(response.url),
        }
        response.close()
        return meta
    except requests.RequestException as exc:
        raise SourceHttpError(f"source url not viable: {url}: {exc}") from exc


def _response_size_bytes(response: requests.Response) -> int | None:
    content_range = str(response.headers.get("Content-Range") or "")
    if "/" in content_range:
        total = content_range.rsplit("/", 1)[-1].strip()
        if total.isdigit():
            return int(total)
    if response.status_code == 206:
        return None
    length = response.headers.get("Content-Length")
    if length and str(length).isdigit():
        return int(length)
    return None
