#runner url-only ibge_vegetacao_250mil
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("ibge_vegetacao_250mil")
