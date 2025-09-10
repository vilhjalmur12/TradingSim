# Simulator — Architecture & Design

**Status:** Phase 2 MVP
**Role:** Deterministic paper execution engine consuming Kafka orders + market data, producing fills, positions, and PnL for day-trading practice.

---

## 1) Goals & scope

* **Primary goal:** Deterministic simulation of market/limit order execution for paper trading.
* **MVP scope:**

  * Consume `orders.in` and `md.trades`.
  * Fill marketable orders with slippage + partial fills.
  * Publish `exec.reports` and `positions`.
* **Out-of-scope (for now):** stop orders, IOC/GTC variations, Avro schemas, complex market-impact models.

---

## 2) System context

```
┌───────────────┐       Kafka        ┌───────────────┐
│ Strategy Apps │ ─── orders.in ──► │   Simulator    │
└───────────────┘                   │                │
       ▲                            │                │
       │                ┌──────────►│ exec.reports   │
       │                │           │ positions      │
       │                │           │ pnl.stream(*)  │
┌───────────────┐       │           └───────────────┘
│   Ingestor    │ ─ md.trades ──────┘
└───────────────┘
```

\* `pnl.stream` is planned extension (Phase 2.1) once quotes are integrated.

---

## 3) High-level design

### 3.1 Components

* **Kafka Consumers (`consumer.py`)**

  * Subscribes to `orders.in` and `md.trades`.
  * Parses JSON payloads (tolerant to schema drift).
  * Maintains last trade per symbol.

* **Matcher (`matcher.py`)**

  * Core logic: determines if order is marketable given last trade.
  * Applies slippage model and partial fill model.
  * Updates `PositionBook`.

* **Pricing Models (`pricing.py`)**

  * **SlippageModel:** apply fixed bps adjustment against last trade price.
  * **PartialFillModel:** probabilistic partial fills based on last trade size.

* **Position State (`state.py`)**

  * Tracks per-user, per-symbol position (qty, avg\_price, realized PnL).
  * Updates incrementally on each fill.

* **Kafka Producer (`producer.py`)**

  * Publishes execution reports, positions, and pnl.stream.
  * Idempotent producer with delivery callbacks.

* **Service Entrypoint (`main.py`)**

  * Runs both consumers and matcher loop (asyncio).
  * Hosts FastAPI app with `/health`.
  * Graceful shutdown flushes producer.

---

## 4) Configuration

### Environment variables (core)

| Variable                  | Default         | Purpose                              |
| ------------------------- | --------------- | ------------------------------------ |
| `KAFKA_BOOTSTRAP_SERVERS` | `redpanda:9092` | Broker(s)                            |
| `KAFKA_CLIENT_ID`         | `simulator`     | Producer/consumer client id          |
| `KAFKA_GROUP_ID`          | `simulator-g`   | Consumer group id (offset mgmt)      |
| `TOPIC_ORDERS`            | `orders.in`     | Incoming orders                      |
| `TOPIC_TRADES`            | `md.trades`     | Market data feed                     |
| `TOPIC_EXEC`              | `exec.reports`  | Fills output                         |
| `TOPIC_POS`               | `positions`     | Positions output                     |
| `TOPIC_PNL`               | `pnl.stream`    | PnL output (future)                  |
| `LOG_LEVEL`               | `INFO`          | Logging level                        |
| `APP_VERSION`             | `dev`           | Version tag                          |
| `SIMULATOR_SEED`          | `1337`          | Seed for deterministic PRNG          |
| `SLIPPAGE_BPS`            | `2.5`           | Slippage basis points                |
| `PARTIAL_PROB`            | `0.35`          | Probability of partial fill          |
| `FILL_SIZE_MULTIPLIER`    | `1.2`           | Max fill relative to last trade size |

---

## 5) Data model & schemas

### Orders (`orders.in`)

```json
{
  "ts_client": "2025-09-05T08:15:09.150Z",
  "cl_ord_id": "u123-20250905-0001",
  "user_id": "u123",
  "symbol": "AAPL",
  "side": "BUY",
  "type": "LIMIT",
  "qty": 50,
  "limit_price": 229.20,
  "time_in_force": "DAY",
  "strategy_tag": "vwappullback"
}
```

### Trades (`md.trades`)

```json
{
  "t": "t",
  "symbol": "AAPL",
  "ts": "2025-09-08T13:22:16.862983386Z",
  "price": 240.31,
  "size": 5,
  "id": 9
}
```

### Execution report (`exec.reports`)

```json
{
  "ts_exec": "2025-09-05T08:15:09.212Z",
  "cl_ord_id": "u123-20250905-0001",
  "exec_id": "e-000045",
  "fill_qty": 25,
  "fill_price": 229.20,
  "liquidity": "TAKER",
  "cum_qty": 25,
  "leaves_qty": 25,
  "status": "PARTIAL_FILL",
  "slippage_bps": 2.5
}
```

### Position (`positions`)

```json
{
  "ts": "2025-09-05T08:15:09.300Z",
  "user_id": "u123",
  "symbol": "AAPL",
  "qty": 50,
  "avg_price": 229.22,
  "unrealized_pnl": 1.25,
  "realized_pnl": 0.00
}
```

---

## 6) Reliability & determinism

* **Replayable:**
  Deterministic fills when replaying the same order + trade sequence (fixed PRNG seed).
* **Error tolerance:**
  Skips malformed messages instead of crashing.
* **Backpressure:**
  Kafka producer uses idempotence + `acks=all`; flushes on shutdown.
* **Health check:**
  `/health` returns `{"status":"ok"}` if service is up.

---

## 7) Observability

* Logs each emitted execution report.
* Planned: Prometheus metrics (`sim_messages_out_total`, `sim_fills_total`, `sim_slippage_bps`).
* Grafana dashboards: slippage histograms, fill ratio, open positions, unrealized PnL.

---

## 8) Performance targets (MVP)

* Fill calc latency: **<10 ms p99**.
* Throughput: 50–200 orders/s in dev.
* Deterministic replay up to thousands of orders/s in batch mode.

---

## 9) Deployment model

* **Container:** `python:3.11-slim` + Poetry.
* **Compose:** service on `tradingnet`, depends on Redpanda.
* **Ports:**

  * 8089 — `/health` (FastAPI)
  * 9109 — future Prometheus metrics

---

## 10) Developer workflow

* **Install (local):** `make simulator.install`.
* **Run (local):** `make simulator.run`.
* **Test:** `make simulator.test`.
* **Docker:** `make simulator.build && make simulator.up && make simulator.check`.

---

## 11) Extensibility roadmap

* Add **IOC/GTC** and stop orders.
* Emit **rejects** for invalid orders.
* Integrate `md.quotes` to calculate **unrealized PnL**.
* Wire **Redis** for hot state caching.
* Add **Avro/Protobuf** schemas with Schema Registry.
* Expose Prometheus metrics for slippage, fills, latency.

