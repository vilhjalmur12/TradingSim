RISK_DIR := .

# ---------- Integration tests ----------
IT_DIR := tests/integration

.PHONY: install run build up logs test it.install it.test

install:
	poetry -C $(RISK_DIR) install

run:
	poetry -C $(RISK_DIR) run python -m risk.main

build:
	docker build -t trading/risk:dev $(RISK_DIR)

up:
	docker run --rm --network trading-simulator-stack_tradingnet \
	  --env-file $(RISK_DIR)/.env \
	  --name risk -p 8091:8091 trading/risk:dev

logs:
	docker logs -f risk

test:
	poetry -C $(RISK_DIR) run pytest -q

it.install:
	python3 -m pip install -r $(IT_DIR)/requirements.txt

# Assumes compose stack is already up (redpanda, simulator, risk-engine, ingestor)
it.test: it.install
	pytest -q $(IT_DIR)