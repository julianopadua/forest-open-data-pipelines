from __future__ import annotations

from typing import Any

from forest_pipelines.datasets.url_catalog.http import SourceHttpError, head_metadata
from forest_pipelines.profiling import profiled_item, warning

#arquivos grandes demais para perfil local em sync agendado
LARGE_FILE_BYTES = 50 * 1024 * 1024


def build_url_item(
    *,
    source_url: str,
    filename: str,
    period: str,
    title: str,
    logger: Any,
    source_page_url: str | None = None,
    verify: bool = True,
) -> dict[str, Any]:
    extra: dict[str, Any] = {}
    if source_page_url:
        extra["source_page_url"] = source_page_url

    size: int | None = None
    try:
        meta = head_metadata(source_url, verify=verify)
        size = meta.get("size_bytes") if isinstance(meta.get("size_bytes"), int) else None
    except SourceHttpError:
        size = None

    if size is None or size > LARGE_FILE_BYTES:
        #sem tamanho conhecido o perfil baixaria o arquivo inteiro; o sync agendado soh indexa a url
        item: dict[str, Any] = {
            "kind": "data",
            "period": period,
            "filename": filename,
            "source_url": source_url,
            "title": title,
            "size_bytes": size or 0,
            "profile_status": "skipped",
            "profile_warnings": [
                warning(
                    "profile_skipped_url_only",
                    "Arquivo oficial indexado por URL; o portal redireciona para a fonte sem perfil local.",
                )
            ],
        }
        item.update(extra)
        return item

    return profiled_item(
        source_url=source_url,
        filename=filename,
        period=period,
        title=title,
        logger=logger,
        extra=extra or None,
    )
