#runner url-only ibge_biomas_brasil
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("ibge_biomas_brasil")
