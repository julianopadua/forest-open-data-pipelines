#runner url-only ibama_fiscalizacao_auto_infracao
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("ibama_fiscalizacao_auto_infracao")
