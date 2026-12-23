#runner url-only ibama_fiscalizacao_termo_embargo
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("ibama_fiscalizacao_termo_embargo")
