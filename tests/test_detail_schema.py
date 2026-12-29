from __future__ import annotations

import json
import ssl
import zipfile
from pathlib import Path

import pytest

from forest_pipelines.detail.build import build_detail_document
from forest_pipelines.detail.fetch import (
    FetchOutcome,
    classify_bndes_failure,
    delete_temp_file,
    download_to_temp,
    plone_download_url,
)
from forest_pipelines.detail.schema import (
    apply_dataset_meanings,
    detail_storage_path,
    failed_detail,
    merge_column_meanings,
    unknown_column,
    validate_detail_shape,
)
from forest_pipelines.detail.select import latest_item, series_key
from forest_pipelines.profiling import extract_schema_from_path, now_iso


def test_series_key_groups_10min_partitions() -> None:
    first = {"filename": "focos_10min_20260531_1440.csv", "kind": "data"}
    second = {"filename": "focos_10min_20260531_1220.csv", "kind": "data"}
    assert series_key(first) == series_key(second)
    latest = latest_item(
        [
            {"filename": "focos_10min_20260531_1220.csv", "period": "2026-05-31"},
            {"filename": "focos_10min_20260531_1440.csv", "period": "2026-05-31"},
        ]
    )
    assert latest is not None
    assert latest["filename"] == "focos_10min_20260531_1440.csv"


def test_plone_download_url_from_view_page() -> None:
    url = (
        "https://www.gov.br/cvm/pt-br/centrais-de-conteudo/publicacoes/"
        "series-historicas/emissores/cias-abertas.ods/view"
    )
    assert plone_download_url(url) == (
        "https://www.gov.br/cvm/pt-br/centrais-de-conteudo/publicacoes/"
        "series-historicas/emissores/cias-abertas.ods/@@download/file"
    )
    assert plone_download_url(plone_download_url(url) or "") is None


def test_detail_storage_path_replaces_trailing_manifest() -> None:
    assert (
        detail_storage_path("inpe/bdqueimadas/focos_br_ref/manifest.json")
        == "inpe/bdqueimadas/focos_br_ref/detail.json"
    )
    assert detail_storage_path("/cvm/processo_sancionador/manifest.json") == (
        "cvm/processo_sancionador/detail.json"
    )


def test_detail_storage_path_rejects_non_manifest() -> None:
    with pytest.raises(ValueError):
        detail_storage_path("inpe/bdqueimadas/focos_br_ref/detail.json")


def test_failed_detail_has_no_invented_columns() -> None:
    detail = failed_detail(
        dataset_id="faostat_qcl",
        generated_at=now_iso(),
        warning_message="Published manifest is missing (HTTP 400).",
    )
    assert detail["schema_version"] == "1.0"
    assert detail["generation_status"] == "failed"
    assert detail["files"] == []
    assert detail["undownloadable_files"] == []
    assert validate_detail_shape(detail) == []
    dumped = json.dumps(detail)
    assert "columns" not in dumped


def test_unknown_column_defaults() -> None:
    column = unknown_column("lat", "number")
    assert column["meaning"] is None
    assert column["meaning_source"] == "unknown"
    assert column["meaning_confidence"] is None


def test_merge_column_meanings_hook() -> None:
    detail = {
        "files": [
            {
                "tables": [
                    {
                        "columns": [unknown_column("lat", "number")],
                    }
                ]
            }
        ]
    }
    merged = merge_column_meanings(
        detail,
        {
            "lat": {
                "meaning": "Latitude of the fire focus.",
                "meaning_source": "official_dictionary",
                "meaning_confidence": "high",
                "dictionary_url": "https://example.test/dictionary.pdf",
            }
        },
    )
    column = merged["files"][0]["tables"][0]["columns"][0]
    assert column["meaning_source"] == "official_dictionary"
    assert column["meaning"] == "Latitude of the fire focus."
    assert detail["files"][0]["tables"][0]["columns"][0]["meaning_source"] == "unknown"


def test_cnuc_accented_column_matches_stripped_map_key() -> None:
    detail = {
        "dataset_id": "mma_cnuc_unidades_conservacao",
        "files": [
            {
                "tables": [
                    {"columns": [unknown_column("Código UC", "string")]},
                ]
            }
        ],
        "dictionary": None,
    }
    merged = apply_dataset_meanings(
        detail,
        {
            "dictionary": {
                "source_url": "https://example.test/cnuc.pdf",
                "filename": "cnuc.pdf",
                "status": "ok",
            },
            "columns": {
                "Cdigo UC": {
                    "meaning": "Código UC: código de identificação da UC.",
                    "meaning_source": "official_dictionary",
                    "meaning_confidence": "high",
                    "dictionary_url": "https://example.test/cnuc.pdf",
                }
            },
        },
    )
    column = merged["files"][0]["tables"][0]["columns"][0]
    assert column["name"] == "Código UC"
    assert column["meaning_source"] == "official_dictionary"
    assert "Código UC" in column["meaning"]
    assert merged["dictionary"]["filename"] == "cnuc.pdf"


def test_unmapped_column_stays_unknown() -> None:
    detail = {
        "files": [{"tables": [{"columns": [unknown_column("mystery", "string")]}]}],
    }
    merged = merge_column_meanings(
        detail,
        {
            "lat": {
                "meaning": "Latitude",
                "meaning_source": "official_dictionary",
                "meaning_confidence": "high",
            }
        },
    )
    column = merged["files"][0]["tables"][0]["columns"][0]
    assert column["meaning_source"] == "unknown"
    assert column["meaning"] is None


def test_ods_header_skips_title_rows() -> None:
    from forest_pipelines.profiling import _ods_columns_from_row, _ods_header_index

    rows = [
        [],
        ["Informe diario"],
        [],
        ["Fonte: CVM", "Atencao"],
        [],
        ["", "Valor Total da Captacao", "Valor Total dos Resgates"],
        ["2/1/2012", "15", "11"],
    ]
    assert _ods_header_index(rows) == 5
    assert _ods_columns_from_row(rows[5]) == [
        "column_1",
        "Valor Total da Captacao",
        "Valor Total dos Resgates",
    ]


def test_extract_gzip_csv_schema(tmp_path: Path) -> None:
    import gzip

    path = tmp_path / "sample.csv.gz"
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        handle.write("ref;ordem\n1;2\n")
    schema = extract_schema_from_path(path, filename="sample.csv.gz")
    assert schema["file_type"] == "gz"
    assert [col["name"] for col in schema["tables"][0]["columns"]] == ["ref", "ordem"]


def test_extract_csv_bytes_with_xlsx_name(tmp_path: Path) -> None:
    path = tmp_path / "sheet.xlsx"
    path.write_text("CPF;Nome\n1;Ana\n", encoding="utf-8")
    schema = extract_schema_from_path(path, filename="sheet.xlsx")
    assert schema["shape"]["kind"] == "table"
    assert [col["name"] for col in schema["tables"][0]["columns"]] == ["CPF", "Nome"]


def test_extract_csv_schema(tmp_path: Path) -> None:
    path = tmp_path / "sample.csv"
    path.write_text("lat,lon,uf\n-1.2,-48.1,PA\n-2.0,-47.0,PA\n", encoding="utf-8")
    schema = extract_schema_from_path(path, filename="sample.csv")
    assert schema["shape"]["kind"] == "table"
    table = schema["tables"][0]
    assert [col["name"] for col in table["columns"]] == ["lat", "lon", "uf"]
    types = {col["name"]: col["inferred_type"] for col in table["columns"]}
    assert types["lat"] == "number"
    assert types["uf"] == "string"


def test_extract_csv_with_field_larger_than_default_limit(tmp_path: Path) -> None:
    path = tmp_path / "wide.csv"
    huge = "x" * 200_000
    path.write_text(f"id,ementa\n1,{huge}\n", encoding="utf-8")
    schema = extract_schema_from_path(path, filename="wide.csv")
    table = schema["tables"][0]
    assert [col["name"] for col in table["columns"]] == ["id", "ementa"]
    assert schema["shape"]["row_count"] == 1


def test_extract_semicolon_csv_with_commas_in_text(tmp_path: Path) -> None:
    path = tmp_path / "cvm.csv"
    path.write_text(
        "NUP;Objeto;Ementa\n1;Apurar;Texto, com virgula, no campo\n",
        encoding="utf-8",
    )
    schema = extract_schema_from_path(path, filename="cvm.csv")
    table = schema["tables"][0]
    assert [col["name"] for col in table["columns"]] == ["NUP", "Objeto", "Ementa"]


def test_extract_zip_and_shapefile_dbf(tmp_path: Path) -> None:
    dbf = tmp_path / "layer.dbf"
    # minimal DBF with one character field NAME
    header = bytearray(32)
    header[0] = 0x03
    header[4:8] = (1).to_bytes(4, "little")
    header[8:10] = (65).to_bytes(2, "little")
    header[10:12] = (12).to_bytes(2, "little")
    field = bytearray(32)
    field[0:4] = b"NAME"
    field[11] = ord("C")
    field[16] = 10
    terminator = b"\x0d"
    record = b" " + b"TI FOO    "
    dbf.write_bytes(bytes(header) + bytes(field) + terminator + record)

    zip_path = tmp_path / "layer.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.write(dbf, arcname="layer.dbf")
        zf.writestr("layer.shp", b"shp")

    schema = extract_schema_from_path(zip_path, filename="layer.zip")
    assert schema["shape"]["kind"] == "archive"
    assert schema["shape"]["member_count"] == 2
    assert schema["tables"]
    assert schema["tables"][0]["columns"][0]["name"] == "NAME"


def test_bndes_vm_tls_is_unreachable_unless_alternate_proves_http() -> None:
    tls = ssl.SSLError("UNEXPECTED_EOF_WHILE_READING")
    classified = classify_bndes_failure(vm_error=tls, alternate_error=ssl.SSLError("handshake"))
    assert classified["download_status"] == "unreachable_from_vm"
    assert classified["vm_tls_failure"] is True

    http_fail = classify_bndes_failure(vm_error=tls, alternate_http_status=404)
    assert http_fail["download_status"] == "failed"
    assert http_fail["reason"] == "http_404"

    import socket

    dns_fail = classify_bndes_failure(vm_error=tls, alternate_error=socket.gaierror("dns"))
    assert dns_fail["download_status"] == "failed"
    assert dns_fail["reason"] == "dns_failure"


def test_download_to_temp_deletes_on_extract_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[Path] = []

    def fake_probe(url: str, timeout: int = 45, verify: bool = True) -> FetchOutcome:
        return FetchOutcome(download_status="ok", size_bytes=8, content_type="text/csv", http_status=200)

    class FakeResponse:
        status_code = 200
        url = "https://example.test/sample.csv"
        headers = {"Content-Type": "text/csv"}

        def iter_content(self, chunk_size: int):
            yield b"a,b\n1,2\n"

        def close(self) -> None:
            return None

    monkeypatch.setattr("forest_pipelines.detail.fetch.probe_url", fake_probe)
    monkeypatch.setattr(
        "forest_pipelines.detail.fetch._request",
        lambda *args, **kwargs: FakeResponse(),
    )

    outcome = download_to_temp(
        "https://example.test/sample.csv",
        tmp_path,
        filename="sample.csv",
    )
    assert outcome.path is not None
    created.append(outcome.path)
    assert outcome.path.exists()
    delete_temp_file(outcome.path)
    assert not created[0].exists()


def test_build_detail_document_missing_manifest() -> None:
    detail = build_detail_document(
        dataset_id="world_bank_wdi_bulk",
        manifest=None,
        manifest_http_status=400,
    )
    assert detail["generation_status"] == "failed"
    assert detail["files"] == []
    assert "400" in detail["warnings"][0]["message"]
    assert validate_detail_shape(detail) == []
