.PHONY: simulator.install simulator.run simulator.build simulator.up simulator.logs simulator.test

SIMULATOR_DIR := .
NETWORK := trading-simulator-stack_tradingnet

install:
	poetry -C $(SIMULATOR_DIR) install


run:
	set -a; . $(SIMULATOR_DIR)/.env; set +a; \
	poetry -C $(SIMULATOR_DIR) run python -m simulator.main


build:
	docker build -t trading/simulator:dev $(SIMULATOR_DIR)


up:
	docker run --rm --network $(NETWORK) --env-file $(SIMULATOR_DIR)/.env \
	--name simulator -p 8089:8089 trading/simulator:dev


logs:
	docker logs -f simulator


test:
	poetry -C $(SIMULATOR_DIR) run pytest -q

check:
	../../scripts/simulator_check.sh
