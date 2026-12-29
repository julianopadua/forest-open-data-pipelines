from __future__ import annotations

import re
from typing import Any

ALWAYS_FULL_DATASET_IDS = {
    "bndes_operacoes_financiamento",
    "ibama_fiscalizacao_auto_infracao",
    "ibama_fiscalizacao_termo_embargo",
    "funai_terras_indigenas",
    "sfb_cnfp_florestas_publicas",
    "inpe_deter_amazonia",
    "tesouro_estoque_dpf",
    "mma_fnmc_projetos",
    "bcb_sgs_series_nucleo",
    "ide_sisema_ucs_estaduais_mg",
}

CURRENT_PERIODS = {"current", "atual", "vigente", "latest"}
FULL_EXTRACT_ITEM_LIMIT = 12
_COMPACT_DATETIME = re.compile(r"(?:19|20)\d{6}(?:[_-]?\d{3,4})?")
_DATE_TOKEN = re.compile(
    r"(?:19|20)\d{2}(?:[-_/]?(?:0[1-9]|1[0-2])(?:[-_/]?(?:0[1-9]|[12]\d|3[01]))?)?"
)
_TIME_TOKEN = re.compile(r"(?<!\d)\d{3,4}(?!\d)")
_MONTH_TOKEN = re.compile(
    r"(janeiro|fevereiro|marco|março|abril|maio|junho|julho|agosto|setembro|outubro|novembro|dezembro)",
    re.IGNORECASE,
)


def series_key(item: dict[str, Any]) -> str:
    filename = str(item.get("filename") or "")
    stem = filename.rsplit(".", 1)[0]
    stem = _COMPACT_DATETIME.sub("", stem)
    stem = _DATE_TOKEN.sub("", stem)
    stem = _MONTH_TOKEN.sub("", stem)
    stem = _TIME_TOKEN.sub("", stem)
    stem = re.sub(r"[_\-\s]+", "_", stem).strip("_").lower()
    kind = str(item.get("kind") or "data")
    suffix = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    return f"{kind}:{stem}:{suffix}"


def _period_sort_key(item: dict[str, Any]) -> tuple:
    period = str(item.get("period") or "")
    filename = str(item.get("filename") or "")
    current = 1 if period.strip().lower() in CURRENT_PERIODS else 0
    digits = re.findall(r"\d+", period + " " + filename)
    numeric = tuple(int(part) for part in digits) if digits else (0,)
    return (current, numeric, period, filename)


def latest_item(items: list[dict[str, Any]]) -> dict[str, Any] | None:
    if not items:
        return None
    return sorted(items, key=_period_sort_key)[-1]


def select_full_extract_urls(
    items: list[dict[str, Any]],
    *,
    dataset_id: str,
) -> set[str]:
    data_items = [
        item
        for item in items
        if isinstance(item, dict) and isinstance(item.get("source_url"), str) and item.get("source_url")
    ]
    if dataset_id in ALWAYS_FULL_DATASET_IDS or len(data_items) <= FULL_EXTRACT_ITEM_LIMIT:
        return {str(item["source_url"]) for item in data_items}

    selected: set[str] = set()
    groups: dict[str, list[dict[str, Any]]] = {}
    for item in data_items:
        groups.setdefault(series_key(item), []).append(item)

    for group in groups.values():
        latest = latest_item(group)
        if latest is not None:
            selected.add(str(latest["source_url"]))
        latest_columns = tuple(latest.get("columns") or []) if latest else tuple()
        for item in group:
            columns = item.get("columns")
            if isinstance(columns, list) and latest_columns and tuple(columns) != latest_columns:
                selected.add(str(item["source_url"]))
            period = str(item.get("period") or "").strip().lower()
            if period in CURRENT_PERIODS:
                selected.add(str(item["source_url"]))
    return selected


def column_signature(tables: list[dict[str, Any]]) -> tuple[tuple[str, ...], ...]:
    signature = []
    for table in tables:
        names = tuple(str(col.get("name") if isinstance(col, dict) else col) for col in (table.get("columns") or []))
        signature.append(names)
    return tuple(signature)
