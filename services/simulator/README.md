# Simulator Service

Paper execution engine for day-trading practice.
Consumes normalized market data (`md.trades`, etc.) and client orders (`orders.in`), applies a deterministic fill model (slippage, partial fills), and publishes execution reports, positions, and PnL.

---

## ✨ Features

* Deterministic paper trading fills:

  * Market & limit order handling
  * Slippage model (bps)
  * Partial fills (probability-based)
* Publishes execution lifecycle:

  * `exec.reports` — per-fill reports
  * `positions` — per-user, per-symbol positions
  * `pnl.stream` — realized/unrealized PnL (WIP)
* Health endpoint (`:8089/health`).
* Configurable via `.env`.
* Unit tests for matcher, pricing, and fill logic.

---

## 🚀 Quick start (Docker)

### 1. Prerequisites

* Docker & Docker Compose
* Running local infra stack (`infra/docker-compose.yaml`): Redpanda, Prometheus, Grafana.
* Ingestor running to provide `md.trades`.

### 2. Configure environment

Copy the example env file:

```bash
cp services/simulator/.env.example services/simulator/.env
```

Adjust if needed (symbols, seeds, slippage).

### 3. Build & run

```bash
make simulator.build
make simulator.up
```

### 4. Verify

Health:

```bash
curl -fsS localhost:8089/health
# {"status":"ok","version":"dev"}
```

Check logs:

```bash
make simulator.logs
```

Consume Kafka:

```bash
docker compose -f infra/docker-compose.yaml exec redpanda \
  rpk topic consume exec.reports -n 5 --offset end
```

---

## 🔧 Local development

### 1. Prerequisites

* **Python 3.11**
* **Poetry** (dependency manager)
* **Make**

### 2. Install dev dependencies

```bash
make simulator.install
```

This runs `poetry install` inside `services/simulator`, pulling in both main and dev dependencies (`pytest`, `ruff`, etc.).

### 3. Run locally

```bash
make simulator.run
```

### 4. Run tests

```bash
make simulator.test
```

This executes `pytest` against `services/simulator/tests`.

---

## 🩺 Diagnostics

Run a full health check + smoke test from the ROOT of the project:

```bash
make simulator.check
```

This verifies:

* container is running,
* `/health` responds,
* synthetic trades can be injected,
* Kafka topics exist and contain messages,
* orders produce fills (`exec.reports` / `positions`).

---

## 📊 Kafka Topics

* `orders.in` — order submissions
* `exec.reports` — execution reports
* `positions` — net positions per user/symbol
* `pnl.stream` — PnL stream (realized/unrealized)

---

## 📈 Prometheus Metrics (planned)

* `sim_messages_out_total{topic=...}`
* `sim_fills_total{status=FILLED|PARTIAL}`
* `sim_slippage_bps_histogram`
* `sim_build_info{version=...}`

---

## 🛠️ Development notes

* Code lives under `services/simulator/src/simulator/`.
* Tests live in `services/simulator/tests/`.
* Configurable via `services/simulator/.env`.
* For experiments, run:

  ```bash
  poetry -C services/simulator run python -m simulator.main
  ```
