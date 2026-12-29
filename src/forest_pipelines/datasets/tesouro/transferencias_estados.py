#runner url-only tesouro_transferencias_estados
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("tesouro_transferencias_estados")
