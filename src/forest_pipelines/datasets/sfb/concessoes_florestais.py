#runner url-only sfb_concessoes_florestais
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("sfb_concessoes_florestais")
