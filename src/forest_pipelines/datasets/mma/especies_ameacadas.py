#runner url-only mma_especies_ameacadas
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("mma_especies_ameacadas")
