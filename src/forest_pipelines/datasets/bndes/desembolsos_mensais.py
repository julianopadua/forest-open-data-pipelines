#runner url-only bndes_desembolsos_mensais
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("bndes_desembolsos_mensais")
