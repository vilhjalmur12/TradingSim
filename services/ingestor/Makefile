.PHONY: build up logs install run test

DC = docker compose -f ../../infra/docker-compose.yaml

# ---------- Ingestor (dev) ----------
INGESTOR_DIR := ./
ENV_FILE     := ../../config/ingestor.env
SYMS_FILE    := ../../config/symbols.yaml


## Install dev deps locally using Poetry (incl. pytest, ruff, etc.)
install:
	@command -v poetry >/dev/null 2>&1 || { echo "❌ Poetry not found. Install with: pipx install poetry"; exit 1; }
	@echo "🔧 Installing dev dependencies in $(INGESTOR_DIR)…"
	@cd $(INGESTOR_DIR) && poetry install
	@echo "✅ Done. Use 'make ingestor.run' to start locally."

## Run the ingestor locally with your env + symbols.yaml (outside Docker)
## Reads config from config/ingestor.env (recommended).
run:
	@command -v poetry >/dev/null 2>&1 || { echo "❌ Poetry not found. Install with: pipx install poetry"; exit 1; }
	@test -f $(ENV_FILE) || { echo "❌ $(ENV_FILE) missing. Copy and edit:\n    cp config/ingestor.env.example $(ENV_FILE)"; exit 2; }
	@echo "▶️  Starting ingestor locally (Poetry)…"
	@set -a; . $(ENV_FILE); set +a; \
	SYMBOLS_YAML="$(SYMS_FILE)" \
	poetry -C $(INGESTOR_DIR) run python -m ingestor.main

## Run unit tests locally (auto-discovers tests in services/ingestor/tests)
test:
	@command -v poetry >/dev/null 2>&1 || { echo "❌ Poetry not found. Install with: pipx install poetry"; exit 1; }
	@echo "🧪 Running tests…"
	@poetry -C $(INGESTOR_DIR) run pytest -q

build:
	$(info Building ingestor...)
	$(DC) build ingestor


up:
	$(info Starting ingestor...)
	$(DC) up -d ingestor


logs:
	$(DC) logs -f ingestor

# Run health, metrics, and data checks
check:
	@../../scripts/ingestor_check.sh
