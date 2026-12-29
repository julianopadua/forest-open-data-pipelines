# URL-only source schedules

These datasets index official source URLs. Sync writes `manifest.json` only. Payload files stay on the publisher hosts.

| Dataset id | Cadence | Workflow |
| --- | --- | --- |
| `ibama_fiscalizacao_auto_infracao` | daily | `.github/workflows/daily_url_catalog_sync.yml` |
| `ibama_fiscalizacao_termo_embargo` | daily | `.github/workflows/daily_url_catalog_sync.yml` |
| `inpe_deter_amazonia` | daily | `.github/workflows/daily_url_catalog_sync.yml` |
| `inpe_deter_cerrado` | daily | `.github/workflows/daily_url_catalog_sync.yml` |
| `bcb_sgs_series_nucleo` | daily | `.github/workflows/daily_url_catalog_sync.yml` |
| `funai_terras_indigenas` | monthly | `.github/workflows/monthly_url_catalog_sync.yml` |
| `ide_sisema_ucs_estaduais_mg` | monthly | `.github/workflows/monthly_url_catalog_sync.yml` |
| `bndes_operacoes_financiamento` | monthly | `.github/workflows/monthly_url_catalog_sync.yml` |
| `bndes_desembolsos_mensais` | monthly | `.github/workflows/monthly_url_catalog_sync.yml` |
| `tesouro_estoque_dpf` | monthly | `.github/workflows/monthly_url_catalog_sync.yml` |
| `tesouro_resultado_rtn` | monthly | `.github/workflows/monthly_url_catalog_sync.yml` |
| `tesouro_transferencias_estados` | monthly | `.github/workflows/monthly_url_catalog_sync.yml` |
| `bcb_sicor_credito_rural` | monthly | `.github/workflows/monthly_url_catalog_sync.yml` |
| `sfb_cnfp_florestas_publicas` | annual | `.github/workflows/annual_url_catalog_sync.yml` |
| `sfb_concessoes_florestais` | annual | `.github/workflows/annual_url_catalog_sync.yml` |
| `mma_fnmc_projetos` | annual | `.github/workflows/annual_url_catalog_sync.yml` |
| `mma_fnma_projetos` | annual | `.github/workflows/annual_url_catalog_sync.yml` |
| `mma_especies_ameacadas` | annual | `.github/workflows/annual_url_catalog_sync.yml` |
| `ibge_biomas_brasil` | annual | `.github/workflows/annual_url_catalog_sync.yml` |
| `ibge_vegetacao_250mil` | annual | `.github/workflows/annual_url_catalog_sync.yml` |

IDE-Sisema updates irregularly. Monthly is the closest schedule.

CKAN runners rediscover current resource URLs and versioned filenames on each sync. IBAMA tries CKAN first and falls back to the official blob URLs when the catalog portal blocks automated clients. BCB SGS catalogs Selic (series 11), USD/BRL (series 1), and IPCA (series 433) with a 10-year query window. IBGE runners rediscover the current GeoFTP file or `versao_YYYY` folder. SICOR confirms the official yearly gzip files from 2013 through the current year.

Local commands:

```bash
make sync-url-daily
make sync-url-monthly
make sync-url-annual
```

Do not run these against the live bucket unless a publish is intended. The GitHub workflows use repository secrets after merge.
