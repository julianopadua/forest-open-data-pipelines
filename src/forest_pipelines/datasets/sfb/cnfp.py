#runner url-only sfb_cnfp_florestas_publicas
from forest_pipelines.datasets.url_catalog.sync import make_sync

sync = make_sync("sfb_cnfp_florestas_publicas")
