from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import yaml

from forest_pipelines.datasets.url_catalog import items as items_module
from forest_pipelines.datasets.url_catalog import sync as sync_module
from forest_pipelines.registry.datasets import RUNNERS

URL_CATALOG_IDS = (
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


class Logger:
    def info(self, *args: object, **kwargs: object) -> None:
        return None

    def warning(self, *args: object, **kwargs: object) -> None:
        return None


class FakeStorage:
    def __init__(self) -> None:
        self.uploads: list[tuple[Any, ...]] = []

    def upload_file(self, *args: Any, **kwargs: Any) -> None:
        self.uploads.append((args, kwargs))


def _repo() -> Path:
    return Path(__file__).resolve().parents[1]


def _settings() -> SimpleNamespace:
    return SimpleNamespace(datasets_dir=_repo() / "configs" / "datasets")


def _skip_head(monkeypatch: Any) -> None:
    monkeypatch.setattr(
        items_module,
        "head_metadata",
        lambda *a, **k: {"status_code": 200, "size_bytes": None, "content_type": None, "final_url": ""},
    )
    monkeypatch.setattr(
        sync_module,
        "head_metadata",
        lambda *a, **k: {"status_code": 200, "size_bytes": None, "content_type": None, "final_url": ""},
    )


def test_url_catalog_ids_are_registered_and_catalogued() -> None:
    catalog = yaml.safe_load((_repo() / "configs" / "catalog" / "open_data.yml").read_text(encoding="utf-8"))
    entries = {entry["id"]: entry for entry in catalog["datasets"] if isinstance(entry, dict)}
    for dataset_id in URL_CATALOG_IDS:
        assert dataset_id in RUNNERS
        assert dataset_id in entries
        cfg = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", dataset_id)
        assert entries[dataset_id]["manifest_path"] == f"{cfg['bucket_prefix']}/manifest.json"
        assert entries[dataset_id]["source_url"] == cfg["source_url"]
        assert cfg["schedule"] in {"daily", "monthly", "annual"}


def test_ckan_runner_rediscovers_versioned_filename(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    package = {
        "metadata_modified": "2026-11-19T19:45:41",
        "resources": [
            {
                "name": "Mapa",
                "format": "link",
                "url": "https://mapas.florestal.gov.br/portal/home/item.html?id=abc",
            },
            {
                "name": "Metadados",
                "format": "PDF",
                "url": "https://dados.florestal.gov.br/dataset/x/resource/y/download/metadados_cnfp_2025_2.pdf",
                "last_modified": "2026-11-19T00:00:00",
            },
            {
                "name": "CNFP 2025/2",
                "format": "CSV",
                "url": "https://dados.florestal.gov.br/dataset/x/resource/z/download/dadosabertos_snif_cnfp_2025_2_sfb_novembro_2026.csv",
                "last_modified": "2026-11-19T00:00:00",
            },
        ],
    }
    monkeypatch.setattr(sync_module, "fetch_ckan_package", lambda api_base, package_id: package)
    monkeypatch.setattr(
        sync_module,
        "profile_source_url",
        lambda *a, **k: {
            "sha256": "abc",
            "size_bytes": 10,
            "profile_status": "ok",
            "profile_warnings": [],
        },
    )

    storage = FakeStorage()
    manifest = RUNNERS["sfb_cnfp_florestas_publicas"](
        settings=_settings(), storage=storage, logger=Logger()
    )
    assert manifest["dataset_id"] == "sfb_cnfp_florestas_publicas"
    assert manifest["items"][0]["filename"] == "dadosabertos_snif_cnfp_2025_2_sfb_novembro_2026.csv"
    assert manifest["items"][0]["source_url"].startswith("https://dados.florestal.gov.br/")
    assert manifest["meta"]["metadata_file"]["filename"] == "metadados_cnfp_2025_2.pdf"
    assert storage.uploads == []


def test_tesouro_runner_rediscovers_ckan_resource_id(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    package = {
        "metadata_modified": "2026-12-17T19:00:08",
        "resources": [
            {
                "name": "CSV",
                "format": "CSV",
                "url": "https://www.tesourotransparente.gov.br/ckan/dataset/pkg/resource/new-id/download/estoquedpf.csv",
                "last_modified": "2026-12-17T00:00:00",
            }
        ],
    }
    monkeypatch.setattr(sync_module, "fetch_ckan_package", lambda api_base, package_id: package)
    manifest = RUNNERS["tesouro_estoque_dpf"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    assert "new-id" in manifest["items"][0]["source_url"]
    assert manifest["items"][0]["filename"] == "estoquedpf.csv"


def test_ibama_falls_back_to_official_blob_when_ckan_is_blocked(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)

    def boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("403")

    monkeypatch.setattr(sync_module, "fetch_ckan_package", boom)
    monkeypatch.setattr(sync_module, "get_text", boom)
    storage = FakeStorage()
    manifest = RUNNERS["ibama_fiscalizacao_auto_infracao"](
        settings=_settings(), storage=storage, logger=Logger()
    )
    assert manifest["generation_status"] == "success_partial_fallback"
    assert manifest["items"][0]["filename"] == "auto_infracao_csv.zip"
    assert "stibamadadosabertosprd.blob.core.windows.net" in manifest["items"][0]["source_url"]
    assert storage.uploads == []


def test_funai_scrapes_national_shapefile_and_skips_state_filters(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    html = """
    <a href="https://geoserver.funai.gov.br/geoserver/Funai/ows?service=WFS&amp;version=1.0.0&amp;request=GetFeature&amp;typeName=Funai:tis_poligonais&amp;CQL_FILTER=uf_sigla%20LIKE%20%27%25AC%25%27&amp;outputFormat=SHAPE-ZIP">AC</a>
    <a href="https://geoserver.funai.gov.br/geoserver/Funai/ows?service=WFS&amp;version=1.0.0&amp;request=GetFeature&amp;typeName=Funai%3Atis_poligonais&amp;maxFeatures=10000&amp;outputFormat=SHAPE-ZIP">BR</a>
    """
    monkeypatch.setattr(sync_module, "get_text", lambda *a, **k: html)
    manifest = RUNNERS["funai_terras_indigenas"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    url = manifest["items"][0]["source_url"]
    assert "tis_poligonais" in url
    assert "CQL_FILTER" not in url
    assert manifest["items"][0]["filename"] == "tis_poligonais.zip"


def test_wfs_runner_requires_layer_in_capabilities(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    monkeypatch.setattr(
        sync_module,
        "get_text",
        lambda *a, **k: "<WFS_Capabilities><Name>IDE:ide_2010_mg_unidades_conservacao_estaduais_pol</Name></WFS_Capabilities>",
    )
    manifest = RUNNERS["ide_sisema_ucs_estaduais_mg"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    assert "SHAPE-ZIP" in manifest["items"][0]["source_url"]
    assert manifest["items"][0]["source_url"].startswith("https://geoserver.meioambiente.mg.gov.br/")


def test_deter_runner_indexes_file_delivery_url(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    manifest = RUNNERS["inpe_deter_amazonia"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    assert manifest["items"][0]["source_url"] == (
        "https://terrabrasilis.dpi.inpe.br/file-delivery/download/deter-amz/shape"
    )


def test_bcb_sgs_catalogs_core_series_with_bounded_queries(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    today = date.today()
    try:
        start = today.replace(year=today.year - 10)
    except ValueError:
        start = today.replace(year=today.year - 10, day=28)
    manifest = RUNNERS["bcb_sgs_series_nucleo"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    urls = [item["source_url"] for item in manifest["items"]]
    assert len(urls) == 3
    assert any("bcdata.sgs.11/" in url for url in urls)
    assert any("bcdata.sgs.1/" in url for url in urls)
    assert any("bcdata.sgs.433/" in url for url in urls)
    for url in urls:
        assert f"dataInicial={start.strftime('%d/%m/%Y')}" in url
        assert f"dataFinal={today.strftime('%d/%m/%Y')}" in url
        assert url.startswith("https://api.bcb.gov.br/dados/serie/")
        assert (today - start) <= timedelta(days=3660)
    assert manifest["meta"]["custom_tags"]["series_ids"] == [11, 1, 433]


def test_bounded_sgs_url_handles_leap_day() -> None:
    url = sync_module._bounded_sgs_url(11, today=date(2024, 2, 29))
    assert "dataInicial=28/02/2014" in url
    assert "dataFinal=29/02/2024" in url


def test_ckan_runner_keeps_extra_pdfs_out_of_data_items(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    package = {
        "metadata_modified": "2026-12-19T07:02:32",
        "resources": [
            {
                "name": "Dicionario automaticas",
                "format": "PDF",
                "url": "https://dadosabertos.bndes.gov.br/dataset/x/resource/a/download/dicionario-automaticas.pdf",
            },
            {
                "name": "Dicionario nao automaticas",
                "format": "PDF",
                "url": "https://dadosabertos.bndes.gov.br/dataset/x/resource/b/download/dicionario-nao-automaticas.pdf",
            },
            {
                "name": "Operacoes nao automaticas",
                "format": "CSV",
                "url": "https://dadosabertos.bndes.gov.br/dataset/x/resource/c/download/operacoes-nao-automaticas.csv",
            },
        ],
    }
    monkeypatch.setattr(sync_module, "fetch_ckan_package", lambda api_base, package_id: package)
    monkeypatch.setattr(
        sync_module,
        "profile_source_url",
        lambda *a, **k: {
            "sha256": "abc",
            "size_bytes": 10,
            "profile_status": "ok",
            "profile_warnings": [],
        },
    )
    manifest = RUNNERS["bndes_operacoes_financiamento"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    filenames = [item["filename"] for item in manifest["items"]]
    assert filenames == ["operacoes-nao-automaticas.csv"]
    assert manifest["meta"]["metadata_file"]["filename"] == "dicionario-automaticas.pdf"
    assert manifest["_cli_replace_manifest_items"] is True


def test_mma_fnmc_and_bndes_use_ckan_mode() -> None:
    fnmc = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", "mma_fnmc_projetos")
    bndes = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", "bndes_operacoes_financiamento")
    embargo = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", "ibama_fiscalizacao_termo_embargo")
    assert fnmc["mode"] == "ckan"
    assert bndes["ckan_package_id"] == "operacoes-financiamento"
    assert embargo["mode"] == "ibama"
    assert embargo["schedule"] == "daily"


def test_catalog_ids_and_slugs_are_unique() -> None:
    catalog = yaml.safe_load((_repo() / "configs" / "catalog" / "open_data.yml").read_text(encoding="utf-8"))
    entries = [entry for entry in catalog["datasets"] if isinstance(entry, dict)]
    ids = [entry["id"] for entry in entries]
    slugs = [entry["slug"] for entry in entries]
    assert len(ids) == len(set(ids))
    assert len(slugs) == len(set(slugs))


def test_deter_cerrado_runner_indexes_file_delivery_url(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    manifest = RUNNERS["inpe_deter_cerrado"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    assert manifest["items"][0]["source_url"] == (
        "https://terrabrasilis.dpi.inpe.br/file-delivery/download/deter-cerrado-nb/shape"
    )


def test_ibge_biomas_rediscovers_latest_year_zip(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    html = """
    <a href="Biomas_250mil.zip">old</a>
    <a href="2019_Biomas-e-Sistema-Costeiro-Marinho-do-Brasil-1-250000_shp.zip">2019</a>
    <a href="2025_Biomas-e-Sistema-Costeiro-Marinho-do-Brasil-1-250000_shp.zip">2025</a>
    <a href="Metadados_Biomas_do_Brasil.pdf">meta</a>
    """
    monkeypatch.setattr(sync_module, "get_text", lambda *a, **k: html)
    monkeypatch.setattr(
        sync_module,
        "profile_source_url",
        lambda *a, **k: {
            "sha256": "abc",
            "size_bytes": 10,
            "profile_status": "ok",
            "profile_warnings": [],
        },
    )
    manifest = RUNNERS["ibge_biomas_brasil"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    assert manifest["items"][0]["filename"] == (
        "2025_Biomas-e-Sistema-Costeiro-Marinho-do-Brasil-1-250000_shp.zip"
    )
    assert manifest["meta"]["metadata_file"]["filename"] == "Metadados_Biomas_do_Brasil.pdf"


def test_ibge_vegetacao_picks_latest_version_folder(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)

    def fake_get_text(url: str, *args: Any, **kwargs: Any) -> str:
        if url.rstrip("/").endswith("escala_250_mil"):
            return '<a href="versao_2023/">2023</a><a href="versao_2026/">2026</a>'
        return (
            '<a href="vege_area.zip">area</a>'
            '<a href="vege_tabelas.zip">tabelas</a>'
            '<a href="atributos_vege.pdf">attrs</a>'
        )

    monkeypatch.setattr(sync_module, "get_text", fake_get_text)
    monkeypatch.setattr(
        sync_module,
        "profile_source_url",
        lambda *a, **k: {
            "sha256": "abc",
            "size_bytes": 10,
            "profile_status": "ok",
            "profile_warnings": [],
        },
    )
    manifest = RUNNERS["ibge_vegetacao_250mil"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    filenames = [item["filename"] for item in manifest["items"]]
    assert filenames == ["vege_area.zip", "vege_tabelas.zip"]
    assert all("versao_2026" in item["source_url"] for item in manifest["items"])
    assert manifest["items"][0]["period"] == "2026"


def test_sicor_indexes_available_yearly_gzip_files(monkeypatch: Any) -> None:
    _skip_head(monkeypatch)
    monkeypatch.setattr(sync_module, "date", __import__("datetime").date)

    class FixedDate:
        @staticmethod
        def today() -> date:
            return date(2026, 12, 29)

    monkeypatch.setattr(sync_module, "date", FixedDate)

    def fake_head(url: str, *args: Any, **kwargs: Any) -> dict[str, Any]:
        if url.endswith("2026.gz") or url.endswith("2025.gz"):
            return {"status_code": 200, "size_bytes": None, "content_type": None, "final_url": url}
        raise sync_module.SourceHttpError(f"missing {url}")

    monkeypatch.setattr(sync_module, "head_metadata", fake_head)
    monkeypatch.setattr(items_module, "head_metadata", fake_head)
    monkeypatch.setattr(
        sync_module,
        "profile_source_url",
        lambda *a, **k: {
            "sha256": "abc",
            "size_bytes": 10,
            "profile_status": "ok",
            "profile_warnings": [],
        },
    )
    manifest = RUNNERS["bcb_sicor_credito_rural"](
        settings=_settings(), storage=FakeStorage(), logger=Logger()
    )
    filenames = [item["filename"] for item in manifest["items"]]
    assert filenames == [
        "SICOR_OPERACAO_BASICA_ESTADO_2026.gz",
        "SICOR_OPERACAO_BASICA_ESTADO_2025.gz",
    ]
    assert manifest["generation_status"] == "success_partial_fallback"
    assert manifest["meta"]["metadata_file"]["filename"] == "manualDadosSicorCompleto.pdf"


def test_new_ckan_sources_keep_package_ids() -> None:
    especies = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", "mma_especies_ameacadas")
    fnma = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", "mma_fnma_projetos")
    concessoes = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", "sfb_concessoes_florestais")
    rtn = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", "tesouro_resultado_rtn")
    transf = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", "tesouro_transferencias_estados")
    desembolsos = sync_module.load_dataset_cfg(_repo() / "configs" / "datasets", "bndes_desembolsos_mensais")
    assert especies["ckan_package_id"] == "especies-ameacadas"
    assert fnma["mode"] == "ckan"
    assert concessoes["schedule"] == "annual"
    assert rtn["ckan_package_id"] == "resultado-do-tesouro-nacional"
    assert transf["schedule"] == "monthly"
    assert desembolsos["ckan_package_id"] == "desembolsos-mensais"
