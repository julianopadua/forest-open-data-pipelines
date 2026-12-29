# forest-open-data-pipelines
# Run `make` or `make help` to list all targets.
# Windows: requires Git Bash or WSL (native cmd.exe is not supported).

# ── Platform detection ────────────────────────────────────────────────────────
UNAME_S := $(shell uname -s 2>/dev/null || echo Unknown)

ifneq (,$(filter Darwin Linux,$(UNAME_S)))
    PYTHON := .venv/bin/python
    FPIPE  := .venv/bin/forest-pipelines
    PYTHON_BOOTSTRAP := python3
    RM     := rm -rf
    CLEAN_TARGETS := .venv build dist *.egg-info __pycache__ logs data
else ifeq ($(OS),Windows_NT)
    PYTHON := .venv\Scripts\python.exe
    FPIPE  := .venv\Scripts\forest-pipelines.exe
    PYTHON_BOOTSTRAP := py -3
    RM     := rmdir /s /q
    CLEAN_TARGETS := .venv build dist __pycache__ logs data
else
    PYTHON := .venv/bin/python
    FPIPE  := .venv/bin/forest-pipelines
    PYTHON_BOOTSTRAP := python3
    RM     := rm -rf
    CLEAN_TARGETS := .venv build dist *.egg-info __pycache__ logs data
endif

.DEFAULT_GOAL := help

.PHONY: help
.PHONY: venv install dev check-env
.PHONY: sync sync-force sync-cvm sync-inpe sync-inpe-boletins sync-eia sync-inmet sync-mma-cnuc sync-news sync-all
.PHONY: sync-url-daily sync-url-monthly sync-url-annual
.PHONY: build-report-bdqueimadas build-report-bdqueimadas-force
.PHONY: build-report-bdqueimadas-no-llm build-report-bdqueimadas-force-no-llm
.PHONY: audit-bdqueimadas
.PHONY: publish-catalog
.PHONY: bdqueimadas-social-assets bdqueimadas-social-full
.PHONY: bdqueimadas-daily-social-assets bdqueimadas-daily-social-full
.PHONY: anp-producao-social-assets anp-producao-social-full
.PHONY: research-social-assets research-social-recent research-social-weekly research-social-refresh
.PHONY: freshness-watch freshness-report freshness-classify
.PHONY: test test-verbose
.PHONY: clean

# ── Help ──────────────────────────────────────────────────────────────────────
help: ## Show this help
	@printf "\n  \033[1mforest-open-data-pipelines\033[0m\n"
	@printf "  ──────────────────────────────────────────────────────────\n"
	@awk 'BEGIN{FS=":.*##"} \
	  /^## /{printf "\n  \033[1m%s\033[0m\n", substr($$0,4)} \
	  /^[a-zA-Z_-]+:.*##/{printf "  \033[36m%-30s\033[0m %s\n", $$1, $$2}' \
	  $(MAKEFILE_LIST)
	@printf "\n"

# ── Setup ─────────────────────────────────────────────────────────────────────
## Setup
venv: ## Create Python virtual environment (.venv)
	$(PYTHON_BOOTSTRAP) -m venv .venv

install: venv ## Create .venv and install package in editable mode
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e .

dev: venv ## Create .venv and install with dev dependencies (includes pytest)
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev]"

check-env: ## Verify all required environment variables are set
	@set -a; [ ! -f .env ] || . ./.env; set +a; \
	ok=1; \
	for var in SUPABASE_URL SUPABASE_SERVICE_ROLE_KEY SUPABASE_BUCKET_OPEN_DATA; do \
	  if [ -z "$${!var}" ]; then \
	    printf "  \033[31m✗\033[0m $$var not set\n"; ok=0; \
	  else \
	    printf "  \033[32m✓\033[0m $$var\n"; \
	  fi; \
	done; \
	if [ -n "$$GROQ_API_KEY" ]; then \
	  printf "  \033[32m✓\033[0m GROQ_API_KEY (optional, needed for --llm targets)\n"; \
	else \
	  printf "  \033[33m-\033[0m GROQ_API_KEY not set (only required for bdqueimadas-social-full)\n"; \
	fi; \
	[ $$ok -eq 1 ] || exit 1

# ── Dataset Sync ──────────────────────────────────────────────────────────────
## Dataset Sync
sync: check-env ## Sync all public API datasets incrementally
	$(FPIPE) sync-all

sync-force: check-env ## Sync all public API datasets and reprofile every source URL
	$(FPIPE) sync-all --force

sync-cvm: ## Sync CVM daily fund information (last 12 months)
	$(FPIPE) sync cvm_fi_inf_diario --latest-months 12

sync-inpe: ## Sync INPE BDQueimadas fire focus data
	$(FPIPE) sync inpe_bdqueimadas_focos

sync-inpe-boletins: ## Sync INPE BDQueimadas integrated bulletins
	$(FPIPE) sync inpe_bdqueimadas_boletins_integrados

sync-eia: ## Sync EIA weekly petroleum data
	$(FPIPE) sync eia_petroleum_weekly

sync-inmet: ## Sync INMET historical weather data
	$(FPIPE) sync inmet_dados_historicos

sync-mma-cnuc: ## Sync MMA CNUC Unidades de Conservacao (CKAN URL catalog)
	$(FPIPE) sync mma_cnuc_unidades_conservacao

sync-url-daily: ## Sync daily URL-only sources (IBAMA, DETER, BCB SGS)
	$(FPIPE) sync ibama_fiscalizacao_auto_infracao
	$(FPIPE) sync ibama_fiscalizacao_termo_embargo
	$(FPIPE) sync inpe_deter_amazonia
	$(FPIPE) sync inpe_deter_cerrado
	$(FPIPE) sync bcb_sgs_series_nucleo

sync-url-monthly: ## Sync monthly URL-only sources (FUNAI, Sisema, BNDES, Tesouro, SICOR)
	$(FPIPE) sync funai_terras_indigenas
	$(FPIPE) sync ide_sisema_ucs_estaduais_mg
	$(FPIPE) sync bndes_operacoes_financiamento
	$(FPIPE) sync bndes_desembolsos_mensais
	$(FPIPE) sync tesouro_estoque_dpf
	$(FPIPE) sync tesouro_resultado_rtn
	$(FPIPE) sync tesouro_transferencias_estados
	$(FPIPE) sync bcb_sicor_credito_rural

sync-url-annual: ## Sync annual URL-only sources (SFB, MMA, IBGE)
	$(FPIPE) sync sfb_cnfp_florestas_publicas
	$(FPIPE) sync sfb_concessoes_florestais
	$(FPIPE) sync mma_fnmc_projetos
	$(FPIPE) sync mma_fnma_projetos
	$(FPIPE) sync mma_especies_ameacadas
	$(FPIPE) sync ibge_biomas_brasil
	$(FPIPE) sync ibge_vegetacao_250mil

sync-news: ## Sync Noticias Agricolas news feed
	$(FPIPE) sync noticias_agricolas_news

sync-all: sync ## Alias for make sync

# ── Reports ───────────────────────────────────────────────────────────────────
## Reports
build-report-bdqueimadas: ## Build and publish BDQueimadas report (prompts for scope + overwrite)
	$(FPIPE) build-report bdqueimadas_overview

build-report-bdqueimadas-force: ## Build and publish BDQueimadas report, overwriting without prompt
	$(FPIPE) build-report bdqueimadas_overview --force

build-report-bdqueimadas-no-llm: ## Build BDQueimadas report (current year, deterministic fallback, no LLM)
	$(FPIPE) build-report bdqueimadas_overview --force --scope current --no-llm

build-report-bdqueimadas-force-no-llm: ## Build BDQueimadas report, full history, no LLM
	$(FPIPE) build-report bdqueimadas_overview --force --scope full --no-llm

build-report-bdqueimadas-refresh: ## Build BDQueimadas report with refreshed mensal CSVs
	$(FPIPE) build-report bdqueimadas_overview --force --refresh-mensal --reference-month previous

# ── Audits ────────────────────────────────────────────────────────────────────
## Audits
audit-bdqueimadas: ## Run audit on INPE BDQueimadas focus dataset; output under docs/audits/
	$(FPIPE) audit-dataset inpe_bdqueimadas_focos

# ── Portal Catalog (SSOT) ─────────────────────────────────────────────────────
## Portal Catalog
publish-catalog: ## Build + upload catalog/open_data_catalog.json and catalog/reports_catalog.json
	$(FPIPE) publish-catalog
# ── Social Media ──────────────────────────────────────────────────────────────
## Social Media
bdqueimadas-social-assets: ## Generate BDQueimadas carousel charts + manifest (no LLM required)
	$(PYTHON) -m forest_pipelines.social --data-dir data/inpe_bdqueimadas --emit-manifest

bdqueimadas-social-full: ## Generate carousel + LLM captions, requires GROQ_API_KEY in .env
	$(PYTHON) -m forest_pipelines.social --data-dir data/inpe_bdqueimadas --emit-manifest --llm

bdqueimadas-daily-social-assets: ## Generate daily BDQueimadas charts + manifest (no LLM required)
	$(PYTHON) -m forest_pipelines.social.bdqueimadas_daily --data-dir data/inpe_bdqueimadas_daily

bdqueimadas-daily-social-full: ## Generate daily BDQueimadas charts + Groq texts
	$(PYTHON) -m forest_pipelines.social.bdqueimadas_daily --data-dir data/inpe_bdqueimadas_daily --llm

anp-producao-social-assets: ## Generate ANP petroleum and gas carousel charts + manifest
	$(PYTHON) -m forest_pipelines.social.anp_producao --data-dir data/anp_producao_petroleo_gas

anp-producao-social-full: ## Generate ANP petroleum and gas carousel + Groq slide texts
	$(PYTHON) -m forest_pipelines.social.anp_producao --data-dir data/anp_producao_petroleo_gas --llm

research-social-assets: ## Research deck (historical, all-time, cited_by_count:desc)
	$(PYTHON) -m forest_pipelines.social.research_trends --mode historical --verbose

research-social-recent: ## Research deck (recent, last 30d, publication_date:desc)
	$(PYTHON) -m forest_pipelines.social.research_trends --mode recent --window-days 30 --verbose

research-social-weekly: ## Research deck (recent, last 7d)
	$(PYTHON) -m forest_pipelines.social.research_trends --mode recent --window-days 7 --verbose

research-social-refresh: ## Drop the current topic/mode/window cache and rerun historical
	$(PYTHON) -m forest_pipelines.social.research_trends --mode historical --refresh --verbose

# Freshness Watch
freshness-watch: ## Observe source freshness signals for social cadence
	$(FPIPE) freshness watch --config configs/freshness/watch.yml

freshness-report: ## Generate social cadence freshness report
	$(FPIPE) freshness report --format md --out data/freshness_watch/reports/social_cadence.md

freshness-classify: ## Classify social presets from freshness history
	$(FPIPE) freshness classify-presets --config configs/freshness/watch.yml --out data/freshness_watch/classification.csv

# ── Tests ─────────────────────────────────────────────────────────────────────
## Tests
test: ## Run test suite
	$(PYTHON) -m pytest

test-verbose: ## Run tests with full output
	$(PYTHON) -m pytest -v

# ── Cleanup ───────────────────────────────────────────────────────────────────
## Cleanup
clean: ## Remove .venv, build artifacts, __pycache__, logs, and data cache
	$(RM) $(CLEAN_TARGETS)
