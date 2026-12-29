from __future__ import annotations

import re
from datetime import date
from pathlib import Path
from typing import Any, Callable
from urllib.parse import unquote, urljoin, urlparse
from xml.etree import ElementTree

import yaml
from bs4 import BeautifulSoup

from forest_pipelines.datasets.url_catalog.http import (
    SourceHttpError,
    get_json,
    get_text,
    head_metadata,
    host_allowed,
)
from forest_pipelines.datasets.url_catalog.items import build_url_item
from forest_pipelines.manifests.build_manifest import build_manifest
from forest_pipelines.profiling import profile_source_url

URL_CATALOG_DATASET_IDS = (
    "ibama_fiscalizacao_auto_infracao",
    "ibama_fiscalizacao_termo_embargo",
    "funai_terras_indigenas",
    "sfb_cnfp_florestas_publicas",
    "ide_sisema_ucs_estaduais_mg",
    "inpe_deter_amazonia",
    "bndes_operacoes_financiamento",
    "tesouro_estoque_dpf",
    "mma_fnmc_projetos",
    "bcb_sgs_series_nucleo",
    "ibge_biomas_brasil",
    "ibge_vegetacao_250mil",
    "mma_especies_ameacadas",
    "mma_fnma_projetos",
    "sfb_concessoes_florestais",
    "inpe_deter_cerrado",
    "tesouro_resultado_rtn",
    "tesouro_transferencias_estados",
    "bndes_desembolsos_mensais",
    "bcb_sicor_credito_rural",
)
PERIOD_DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})")
YEAR_RE = re.compile(r"(20\d{2})")
FILE_HINT_RE = re.compile(
    r"\.(csv|zip|xls|xlsx|json|xml|pdf|shp|geojson|kml|gz)(?:$|\?)",
    re.IGNORECASE,
)
VERSION_DIR_RE = re.compile(r"^versao_(20\d{2})$", re.IGNORECASE)
METADATA_HINT_RE = re.compile(
    r"(meta|metadado|dicionario|dicionário|layout|readme)",
    re.IGNORECASE,
)


def load_dataset_cfg(datasets_dir: Path, dataset_id: str) -> dict[str, Any]:
    for path in sorted(datasets_dir.rglob("*.yml")):
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if isinstance(raw, dict) and raw.get("id") == dataset_id:
            return raw
    raise RuntimeError(f"config yaml not found for dataset id={dataset_id}")


def make_sync(dataset_id: str) -> Callable[..., dict[str, Any]]:
    if dataset_id not in URL_CATALOG_DATASET_IDS:
        raise RuntimeError(f"source url not viable: dataset id nao suportado: {dataset_id}")

    def sync(
        settings: Any,
        storage: Any,
        logger: Any,
        latest_months: int | None = None,
    ) -> dict[str, Any]:
        cfg = load_dataset_cfg(settings.datasets_dir, dataset_id)
        mode = str(cfg.get("mode") or "")
        if mode == "ckan":
            return sync_ckan(cfg, logger)
        if mode == "ibama":
            return sync_ibama(cfg, logger)
        if mode == "funai":
            return sync_funai(cfg, logger)
        if mode == "wfs":
            return sync_wfs(cfg, logger)
        if mode == "direct":
            return sync_direct(cfg, logger)
        if mode == "bcb_sgs":
            return sync_bcb_sgs(cfg, logger)
        if mode == "geoftp":
            return sync_geoftp(cfg, logger)
        if mode == "sicor":
            return sync_sicor(cfg, logger)
        raise RuntimeError(f"unsupported url catalog mode: {mode}")

    sync.__name__ = f"sync_{dataset_id}"
    return sync


def _allowed_hosts(cfg: dict[str, Any]) -> set[str]:
    hosts = cfg.get("allowed_hosts") or []
    return {str(host).strip().lower() for host in hosts if str(host).strip()}


def _period_from_resource(resource: dict[str, Any]) -> str:
    for key in ("last_modified", "created"):
        raw = resource.get(key)
        if isinstance(raw, str):
            match = PERIOD_DATE_RE.match(raw.strip())
            if match:
                return match.group(1)
    name = str(resource.get("name") or resource.get("url") or "")
    year = YEAR_RE.search(name)
    if year:
        return year.group(1)
    return "Atual"


def _filename_from_url(url: str, fallback: str) -> str:
    name = Path(unquote(urlparse(url).path)).name
    return name or fallback


def _is_file_resource(resource: dict[str, Any]) -> bool:
    url = str(resource.get("url") or "")
    fmt = str(resource.get("format") or "").upper()
    if fmt in {"CSV", "ZIP", "XLS", "XLSX", "JSON", "XML", "PDF", "SHP", "GEOJSON", "KML"}:
        return True
    return bool(FILE_HINT_RE.search(url))


def _is_metadata(resource: dict[str, Any]) -> bool:
    target = " ".join(
        [
            str(resource.get("name") or ""),
            str(resource.get("format") or ""),
            str(resource.get("url") or ""),
        ]
    )
    fmt = str(resource.get("format") or "").upper()
    return fmt == "PDF" or bool(METADATA_HINT_RE.search(target))


def fetch_ckan_package(api_base: str, package_id: str) -> dict[str, Any]:
    url = f"{api_base.rstrip('/')}/api/3/action/package_show?id={package_id}"
    last_error: Exception | None = None
    envelope: Any = None
    for _ in range(3):
        try:
            envelope = get_json(url)
            last_error = None
            break
        except Exception as exc:
            last_error = exc
    if last_error is not None:
        raise RuntimeError(f"CKAN package_show falhou para {package_id}: {last_error}") from last_error
    if not isinstance(envelope, dict) or not envelope.get("success"):
        raise RuntimeError(f"CKAN package_show falhou para {package_id}")
    result = envelope.get("result")
    if not isinstance(result, dict):
        raise RuntimeError("CKAN package_show retornou result inesperado")
    return result


def _manifest(
    cfg: dict[str, Any],
    items: list[dict[str, Any]],
    *,
    warnings: list[str],
    metadata_file: dict[str, Any] | None = None,
    custom_tags: dict[str, Any] | None = None,
    release: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if not items:
        raise RuntimeError("source url not viable: nenhum arquivo oficial indexavel")
    status = "success_partial_fallback" if warnings else "success"
    meta: dict[str, Any] = {
        "source_agency": cfg.get("source_agency") or cfg.get("title"),
        "notes": cfg.get("notes")
        or "Indexacao URL-only. Downloads apontam para a fonte oficial.",
        "custom_tags": custom_tags or {},
    }
    if metadata_file:
        meta["metadata_file"] = metadata_file
    if release:
        meta["release"] = release
    manifest = build_manifest(
        dataset_id=str(cfg["id"]),
        title=str(cfg["title"]),
        source_dataset_url=str(cfg["source_url"]),
        bucket_prefix=str(cfg["bucket_prefix"]),
        items=items,
        meta=meta,
        generation_status=status,
        warnings=warnings,
    )
    #redescoberta completa: nao reter URLs antigas, inclusive janelas SGS datadas
    manifest["_cli_replace_manifest_items"] = True
    return manifest


def sync_ckan(cfg: dict[str, Any], logger: Any) -> dict[str, Any]:
    package = fetch_ckan_package(str(cfg["ckan_api_base"]), str(cfg["ckan_package_id"]))
    resources = [r for r in (package.get("resources") or []) if isinstance(r, dict)]
    allowed = _allowed_hosts(cfg)
    warnings: list[str] = []
    data_resources: list[dict[str, Any]] = []
    metadata_resource: dict[str, Any] | None = None

    for resource in resources:
        url = str(resource.get("url") or "").strip()
        if not url:
            continue
        if not _is_file_resource(resource):
            continue
        if not host_allowed(url, allowed):
            warnings.append(
                "Recurso fora dos hosts oficiais omitido: "
                + str(resource.get("name") or url)[:120]
            )
            continue
        if _is_metadata(resource):
            if metadata_resource is None:
                metadata_resource = resource
            continue
        data_resources.append(resource)

    items: list[dict[str, Any]] = []
    for resource in data_resources:
        url = str(resource["url"]).strip()
        filename = _filename_from_url(url, "download")
        items.append(
            build_url_item(
                source_url=url,
                filename=filename,
                period=_period_from_resource(resource),
                title=str(resource.get("name") or filename),
                logger=logger,
                source_page_url=str(cfg["source_url"]),
            )
        )
    items.sort(key=lambda item: str(item.get("period") or ""), reverse=True)

    metadata_file = None
    if metadata_resource:
        murl = str(metadata_resource["url"]).strip()
        mname = _filename_from_url(murl, "metadata.pdf")
        metadata_file = {
            "filename": mname,
            "source_url": murl,
            **profile_source_url(murl, filename=mname, logger=logger),
        }

    release = None
    modified = package.get("metadata_modified")
    if isinstance(modified, str) and len(modified) >= 10:
        release = {"last_release_iso": modified[:10] + "T00:00:00Z"}

    return _manifest(
        cfg,
        items,
        warnings=warnings,
        metadata_file=metadata_file,
        custom_tags={
            "ckan_package_id": cfg.get("ckan_package_id"),
            "indexed_resource_count": len(items),
            "schedule": cfg.get("schedule"),
        },
        release=release,
    )


def _ckan_resources_from_html(html: str, page_url: str) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "html.parser")
    found: list[dict[str, Any]] = []
    seen: set[str] = set()
    for anchor in soup.find_all("a", href=True):
        href = urljoin(page_url, str(anchor["href"]).strip())
        if href in seen or not FILE_HINT_RE.search(href):
            continue
        seen.add(href)
        found.append({"name": anchor.get_text(" ", strip=True) or href, "url": href})
    return found


def sync_ibama(cfg: dict[str, Any], logger: Any) -> dict[str, Any]:
    warnings: list[str] = []
    resources: list[dict[str, Any]] = []
    try:
        package = fetch_ckan_package(str(cfg["ckan_api_base"]), str(cfg["ckan_package_id"]))
        resources = [r for r in (package.get("resources") or []) if isinstance(r, dict)]
    except Exception as exc:
        warnings.append(f"CKAN IBAMA indisponivel nesta execucao: {type(exc).__name__}")
        try:
            html = get_text(str(cfg["source_url"]))
            resources = _ckan_resources_from_html(html, str(cfg["source_url"]))
        except Exception as html_exc:
            warnings.append(
                f"HTML IBAMA indisponivel nesta execucao: {type(html_exc).__name__}"
            )

    allowed = _allowed_hosts(cfg)
    items: list[dict[str, Any]] = []
    metadata_file = None
    for resource in resources:
        url = str(resource.get("url") or "").strip()
        if not url or not host_allowed(url, allowed):
            continue
        filename = _filename_from_url(url, "download")
        if not _is_file_resource(resource) and not FILE_HINT_RE.search(url):
            continue
        if _is_metadata(resource):
            if metadata_file is None:
                metadata_file = {
                    "filename": filename,
                    "source_url": url,
                    **profile_source_url(url, filename=filename, logger=logger),
                }
            continue
        items.append(
            build_url_item(
                source_url=url,
                filename=filename,
                period=_period_from_resource(resource),
                title=str(resource.get("name") or filename),
                logger=logger,
                source_page_url=str(cfg["source_url"]),
            )
        )

    if not items:
        #ckan bloqueia clientes automatizados; confirma o blob oficial por head
        for fallback in cfg.get("fallback_resources") or []:
            if not isinstance(fallback, dict):
                continue
            url = str(fallback.get("url") or "").strip()
            if not url or not host_allowed(url, allowed):
                continue
            try:
                head_metadata(url)
            except SourceHttpError as exc:
                warnings.append(str(exc))
                continue
            items.append(
                build_url_item(
                    source_url=url,
                    filename=str(fallback.get("filename") or _filename_from_url(url, "download")),
                    period="Atual",
                    title=str(fallback.get("title") or fallback.get("filename") or url),
                    logger=logger,
                    source_page_url=str(cfg["source_url"]),
                )
            )
        if items:
            warnings.append(
                "Catalogo CKAN IBAMA nao retornou recursos; links oficiais de blob confirmados por HEAD."
            )

    return _manifest(
        cfg,
        items,
        warnings=warnings,
        metadata_file=metadata_file,
        custom_tags={
            "ckan_package_id": cfg.get("ckan_package_id"),
            "indexed_resource_count": len(items),
            "schedule": cfg.get("schedule"),
        },
    )


def sync_funai(cfg: dict[str, Any], logger: Any) -> dict[str, Any]:
    warnings: list[str] = []
    verify = True
    html = ""
    try:
        html = get_text(str(cfg["source_url"]))
    except Exception:
        try:
            html = get_text(str(cfg["source_url"]), verify=False)
            verify = False
            warnings.append("Pagina FUNAI exigiu verificacao TLS relaxada.")
        except Exception as exc:
            raise RuntimeError(f"source url not viable: pagina FUNAI: {exc}") from exc

    soup = BeautifulSoup(html, "html.parser")
    wanted = str(cfg.get("layer_name") or "tis_poligonais")
    chosen: str | None = None
    for anchor in soup.find_all("a", href=True):
        href = urljoin(str(cfg["source_url"]), str(anchor["href"]).replace("&amp;", "&"))
        if wanted in href and "SHAPE-ZIP" in href.upper() and "CQL_FILTER" not in href.upper():
            chosen = href
            break
    if not chosen:
        chosen = str(cfg.get("fallback_wfs_url") or "")
        if chosen:
            warnings.append("Link SHAPE-ZIP nao encontrado na pagina; usando URL WFS configurada.")
    if not chosen:
        raise RuntimeError("source url not viable: shapefile FUNAI nao encontrado")
    allowed = _allowed_hosts(cfg)
    if allowed and not host_allowed(chosen, allowed):
        raise RuntimeError("source url not viable: host FUNAI fora da lista oficial")

    try:
        head_metadata(chosen, verify=verify)
    except SourceHttpError:
        head_metadata(chosen, verify=False)
        verify = False
        warnings.append("GeoServer FUNAI exigiu verificacao TLS relaxada.")

    item = build_url_item(
        source_url=chosen,
        filename=str(cfg.get("filename") or "tis_poligonais.zip"),
        period="Atual",
        title=str(cfg.get("title")),
        logger=logger,
        source_page_url=str(cfg["source_url"]),
        verify=verify,
    )
    return _manifest(
        cfg,
        [item],
        warnings=warnings,
        custom_tags={"layer_name": wanted, "schedule": cfg.get("schedule")},
    )


def sync_wfs(cfg: dict[str, Any], logger: Any) -> dict[str, Any]:
    capabilities = str(cfg["capabilities_url"])
    layer = str(cfg["layer_name"])
    xml_text = get_text(capabilities)
    if layer not in xml_text:
        #capabilities pode usar prefixo; ainda assim o nome local precisa aparecer
        root = ElementTree.fromstring(xml_text)
        names = [((node.text or "").strip()) for node in root.iter() if node.text]
        if not any(layer in name for name in names):
            raise RuntimeError(f"source url not viable: camada WFS ausente: {layer}")

    download_url = str(cfg["download_url"])
    allowed = _allowed_hosts(cfg)
    if allowed and not host_allowed(download_url, allowed):
        raise RuntimeError("source url not viable: host fora da lista oficial")
    head_metadata(download_url)
    item = build_url_item(
        source_url=download_url,
        filename=str(cfg.get("filename") or "layer.zip"),
        period="Atual",
        title=str(cfg.get("title")),
        logger=logger,
        source_page_url=str(cfg["source_url"]),
    )
    return _manifest(
        cfg,
        [item],
        warnings=[],
        custom_tags={"layer_name": layer, "schedule": cfg.get("schedule")},
    )


def sync_direct(cfg: dict[str, Any], logger: Any) -> dict[str, Any]:
    url = str(cfg["download_url"])
    allowed = _allowed_hosts(cfg)
    if allowed and not host_allowed(url, allowed):
        raise RuntimeError("source url not viable: host fora da lista oficial")
    head_metadata(url)
    item = build_url_item(
        source_url=url,
        filename=str(cfg.get("filename") or _filename_from_url(url, "download")),
        period=str(cfg.get("period") or "Atual"),
        title=str(cfg.get("title")),
        logger=logger,
        source_page_url=str(cfg["source_url"]),
    )
    return _manifest(
        cfg,
        [item],
        warnings=[],
        custom_tags={"schedule": cfg.get("schedule")},
    )


def _bounded_sgs_url(series_id: int, today: date | None = None) -> str:
    end = today or date.today()
    try:
        start = end.replace(year=end.year - 10)
    except ValueError:
        start = end.replace(year=end.year - 10, day=28)
    return (
        "https://api.bcb.gov.br/dados/serie/bcdata.sgs."
        f"{series_id}/dados?formato=csv"
        f"&dataInicial={start.strftime('%d/%m/%Y')}"
        f"&dataFinal={end.strftime('%d/%m/%Y')}"
    )


def sync_bcb_sgs(cfg: dict[str, Any], logger: Any) -> dict[str, Any]:
    series = cfg.get("series") or []
    if not isinstance(series, list) or not series:
        raise RuntimeError("source url not viable: nenhuma serie SGS configurada")
    items: list[dict[str, Any]] = []
    for entry in series:
        if not isinstance(entry, dict):
            continue
        series_id = int(entry["series_id"])
        url = _bounded_sgs_url(series_id)
        allowed = _allowed_hosts(cfg)
        if allowed and not host_allowed(url, allowed):
            raise RuntimeError("source url not viable: host SGS fora da lista oficial")
        head_metadata(url)
        items.append(
            build_url_item(
                source_url=url,
                filename=str(entry.get("filename") or f"sgs_{series_id}.csv"),
                period="Atual",
                title=str(entry.get("title") or f"SGS {series_id}"),
                logger=logger,
                source_page_url=str(entry.get("source_page_url") or cfg["source_url"]),
            )
        )
    return _manifest(
        cfg,
        items,
        warnings=[],
        custom_tags={
            "series_ids": [int(entry["series_id"]) for entry in series if isinstance(entry, dict)],
            "window_years": 10,
            "schedule": cfg.get("schedule"),
        },
    )


def _directory_links(directory_url: str) -> list[tuple[str, str]]:
    base = directory_url if directory_url.endswith("/") else directory_url + "/"
    html = get_text(base)
    soup = BeautifulSoup(html, "html.parser")
    found: list[tuple[str, str]] = []
    seen: set[str] = set()
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        if not href or href.startswith("?") or href in {"../", "./", "/"}:
            continue
        absolute = urljoin(base, href)
        name = Path(unquote(urlparse(absolute).path.rstrip("/"))).name
        if not name or absolute in seen:
            continue
        seen.add(absolute)
        found.append((absolute, name))
    return found


def _year_in_name(name: str) -> int:
    match = YEAR_RE.search(name)
    return int(match.group(1)) if match else 0


def sync_geoftp(cfg: dict[str, Any], logger: Any) -> dict[str, Any]:
    directory = str(cfg["directory_url"])
    allowed = _allowed_hosts(cfg)
    links = _directory_links(directory)
    search_url = directory if directory.endswith("/") else directory + "/"
    warnings: list[str] = []

    if cfg.get("versioned_subdirs"):
        versions: list[tuple[int, str]] = []
        for absolute, name in links:
            match = VERSION_DIR_RE.match(name)
            if match:
                versions.append((int(match.group(1)), absolute if absolute.endswith("/") else absolute + "/"))
        if not versions:
            raise RuntimeError("source url not viable: nenhuma pasta versao_YYYY no diretorio IBGE")
        versions.sort(reverse=True)
        search_url = versions[0][1]
        links = _directory_links(search_url)

    include_filenames = {str(name) for name in (cfg.get("include_filenames") or []) if str(name).strip()}
    filename_regex = str(cfg.get("filename_regex") or "").strip()
    compiled = re.compile(filename_regex, re.IGNORECASE) if filename_regex else None
    metadata_names = {str(name) for name in (cfg.get("metadata_filenames") or []) if str(name).strip()}

    candidates: list[tuple[str, str]] = []
    metadata_candidates: list[tuple[str, str]] = []
    for absolute, name in links:
        if allowed and not host_allowed(absolute, allowed):
            continue
        if name in metadata_names:
            metadata_candidates.append((absolute, name))
            continue
        if include_filenames and name in include_filenames:
            candidates.append((absolute, name))
            continue
        if compiled and compiled.search(name):
            candidates.append((absolute, name))

    if cfg.get("latest_only") and candidates:
        candidates.sort(key=lambda item: (_year_in_name(item[1]), item[1]), reverse=True)
        candidates = [candidates[0]]

    items: list[dict[str, Any]] = []
    for absolute, name in candidates:
        head_metadata(absolute)
        period = str(_year_in_name(name) or _year_in_name(search_url) or "Atual")
        items.append(
            build_url_item(
                source_url=absolute,
                filename=name,
                period=period,
                title=str(cfg.get("title") or name),
                logger=logger,
                source_page_url=str(cfg["source_url"]),
            )
        )

    metadata_file = None
    if metadata_candidates:
        murl, mname = metadata_candidates[0]
        metadata_file = {
            "filename": mname,
            "source_url": murl,
            **profile_source_url(murl, filename=mname, logger=logger),
        }

    return _manifest(
        cfg,
        items,
        warnings=warnings,
        metadata_file=metadata_file,
        custom_tags={
            "directory_url": search_url,
            "indexed_resource_count": len(items),
            "schedule": cfg.get("schedule"),
        },
    )


def sync_sicor(cfg: dict[str, Any], logger: Any) -> dict[str, Any]:
    base = str(cfg["file_base_url"]).rstrip("/")
    prefix = str(cfg.get("filename_prefix") or "SICOR_OPERACAO_BASICA_ESTADO_")
    start_year = int(cfg.get("start_year") or 2013)
    end_year = date.today().year
    allowed = _allowed_hosts(cfg)
    warnings: list[str] = []
    items: list[dict[str, Any]] = []

    for year in range(end_year, start_year - 1, -1):
        filename = f"{prefix}{year}.gz"
        url = f"{base}/{filename}"
        if allowed and not host_allowed(url, allowed):
            raise RuntimeError("source url not viable: host SICOR fora da lista oficial")
        try:
            head_metadata(url)
        except SourceHttpError as exc:
            warnings.append(str(exc))
            continue
        items.append(
            build_url_item(
                source_url=url,
                filename=filename,
                period=str(year),
                title=f"SICOR operacoes {year}",
                logger=logger,
                source_page_url=str(cfg["source_url"]),
            )
        )

    metadata_file = None
    metadata_url = str(cfg.get("metadata_url") or "").strip()
    if metadata_url:
        if allowed and not host_allowed(metadata_url, allowed):
            warnings.append("Metadados SICOR fora dos hosts oficiais.")
        else:
            mname = _filename_from_url(metadata_url, "manualDadosSicorCompleto.pdf")
            metadata_file = {
                "filename": mname,
                "source_url": metadata_url,
                **profile_source_url(metadata_url, filename=mname, logger=logger),
            }

    return _manifest(
        cfg,
        items,
        warnings=warnings,
        metadata_file=metadata_file,
        custom_tags={
            "filename_prefix": prefix,
            "indexed_resource_count": len(items),
            "schedule": cfg.get("schedule"),
        },
    )
