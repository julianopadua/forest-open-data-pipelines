#runner url-only bndes_operacoes_financiamento
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("bndes_operacoes_financiamento")
