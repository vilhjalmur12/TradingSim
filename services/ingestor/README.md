

# Ingestor Service

Alpaca market data → Kafka topics (`md.trades`, `md.quotes`, `md.bars-1s`).  
Provides normalized JSON messages and Prometheus metrics for observability.

---

## ✨ Features

- Connects to Alpaca WebSocket (paper/live).
- Normalizes trades, quotes, and bars into a canonical schema.
- Publishes to Kafka topics (`md.*`).
- Exposes Prometheus metrics (`:9108`).
- Health endpoint (`:8088/health`).
- Configurable via `.env` or `symbols.yaml`.

---

## 🚀 Quick start (Docker)

### 1. Prerequisites
- Docker & Docker Compose
- Running local infra stack (`infra/docker-compose.yaml`): Redpanda, Prometheus, Grafana.
- Alpaca API key/secret (paper account works).

### 2. Configure environment
Copy the example env file and fill in secrets/symbols:

```bash
cp config/ingestor.env.example config/ingestor.env


Edit at least:

```env
ALPACA_API_KEY=your_key
ALPACA_API_SECRET=your_secret
ALPACA_DATA_FEED=iex       # or sip if entitled
SYMBOLS_CSV=AAPL,MSFT,TSLA
```

Alternatively, use `config/symbols.yaml`:

```yaml
symbols:
  - AAPL
  - MSFT
  - TSLA
```

### 3. Build & run

```bash
make build
make up
```

### 4. Verify

Logs:

```bash
make logs
# look for: connected, auth_ok, subscribed
```

Health:

```bash
curl -fsS localhost:8088/health
# {"status":"ok"}
```

Metrics:

```bash
curl -fsS localhost:9108/metrics | grep ingestor
```

Kafka topics:

```bash
docker compose -f infra/docker-compose.yaml exec redpanda \
  rpk topic consume md.trades -n 5
```

---


## 🔧 Local development

### 1. Prerequisites

To work on the ingestor outside Docker you need:

- **Python 3.11**  
  Install via your package manager, [pyenv](https://github.com/pyenv/pyenv), or `asdf`.  
  Verify with:
  ```bash
  python3 --version
  # should be 3.11.x


* **Poetry** (dependency manager)
  Install with [pipx](https://pypa.github.io/pipx/):

  ```bash
  pipx install poetry
  ```

  Verify:

  ```bash
  poetry --version
  ```

* **Kafka CLI (optional)** if you want to consume topics directly outside Docker:
  `rpk` (ships with Redpanda) is available inside the `redpanda` container, so you usually don’t need it locally.

* **Make**
  Already installed on most Linux/macOS. On Windows, install via WSL or GNU make.

### 2. Install dev dependencies

```bash
make ingestor.install
```

This runs `poetry install` inside `services/ingestor`, pulling in both main and dev dependencies (`pytest`, `ruff`, etc.).

### 3. Run the ingestor locally

Make sure you’ve configured `config/ingestor.env` (see Docker section). Then:

```bash
make ingestor.run
```

This exports variables from `config/ingestor.env` and runs:

```bash
poetry -C services/ingestor run python -m ingestor.main
```

### 4. Run tests

```bash
make ingestor.test
```

This executes `pytest` against `services/ingestor/tests`.


---

## 🩺 Diagnostics

Run a full health check from the ROOT of the project:

```bash
make ingestor.check
```

This verifies:

* container is running,
* `/health` responds,
* metrics are exposed,
* Kafka topics exist and contain messages,
* config (feed, symbols) is loaded.

---

## 📊 Kafka Topics

* `md.trades` — normalized trade events
* `md.quotes` — normalized quote events
* `md.bars-1s` — 1-second bars

---

## 📈 Prometheus Metrics

* `ingestor_messages_out_total{topic=...}`
* `ingestor_messages_dropped_total{reason=...}`
* `ingestor_ws_events_total{event=...}`
* `ingestor_ws_client_lag_seconds`
* `ingestor_build_info{version=...}`

---

## 🛠️ Development notes

* Code lives under `services/ingestor/src/ingestor/`.
* Tests live in `services/ingestor/tests/`.
* Configurable via `config/ingestor.env` or `config/symbols.yaml`.
* For quick experiments, you can run:

  ```bash
  poetry -C services/ingestor run python -m ingestor.main
  ```





