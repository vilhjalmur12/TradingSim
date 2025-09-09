.PHONY: up down logs topics seed fmt lint test e2e ci ingestor.build ingestor.up ingestor.logs ingestor.check

DC = docker compose -f infra/docker-compose.yaml

up:
	docker compose -f infra/docker-compose.yaml up -d
	@echo "Waiting for services…"; sleep 5
	bash infra/kafka/create_topics.sh
	$(MAKE) seed

down:
	docker compose -f infra/docker-compose.yaml down -v

logs:
	docker compose -f infra/docker-compose.yaml logs -f

topics:
	bash infra/kafka/create_topics.sh

seed:
	# Run psql from inside the timescaledb container and feed the SQL from the host
	cat scripts/seed_timescaledb.sql | docker compose -f infra/docker-compose.yaml exec -T timescaledb \
		psql -U postgres -d trading >/dev/null || true

fmt:
	rufflehog --version >/dev/null 2>&1 || true
	black services libs
	isort services libs

lint:
	flake8 services libs || true
	mypy services libs || true

test:
	pytest -q

e2e:
	pytest -q tests/e2e

backup:
	bash scripts/project_backup.sh ./ ../TradingSimulatorBackup ./docs

ci: fmt lint test

ingestor.build:
	$(info Building ingestor...)
	docker compose -f infra/docker-compose.yaml build ingestor


ingestor.up:
	$(info Starting ingestor...)
	docker compose -f infra/docker-compose.yaml up -d ingestor


ingestor.logs:
	docker compose -f infra/docker-compose.yaml logs ingestor

# Run health, metrics, and data checks
ingestor.check:
	@scripts/ingestor_check.sh
