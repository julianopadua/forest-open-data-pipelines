#runner url-only tesouro_estoque_dpf
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("tesouro_estoque_dpf")
