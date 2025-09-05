# 1) Objectives & scope

* **Goal:** Practice day-trading in a realistic, low-latency environment using live (or paper) market data, with reproducible simulation, risk controls, and rich observability.
* **Key capabilities**

  * Real-time market data ingestion (Alpaca WebSocket: trades/quotes/bars).
  * Deterministic **paper execution simulator** (fills, slippage, partials).
  * **Risk engine** (hard stops, max daily loss, position/portfolio limits).
  * Strategy interfaces (manual & programmatic).
  * **Replay** from historical Kafka topics for backtests & drills.
  * **Dashboards/alerts** in Grafana for latency, PnL, risk, data quality.

# 2) High-level architecture (streaming)

```
          Alpaca Market Data (WS/REST)
                    │
             [Ingestor Service]
                    │  (normalized events)
                 Kafka Topics
        ┌───────────┼────────────┐
 [Strategy Apps]   [Simulator]   [ETL/Storage]
        │                │              │
  Orders/Signals  Executions/PnL   TimescaleDB/Parquet
        │                │              │
      Redis <——— State/positions ——→ Grafana (dashboards/alerts)
                    │
              Risk Engine (sync path)
```

# 3) Core services & responsibilities

* **Ingestor**

  * Subscribes to Alpaca WS (crypto/equities as needed).
  * Normalizes to canonical schema (see §7) and publishes to Kafka:

    * `md.trades`, `md.quotes`, `md.bars-1s|1m`, `md.status`.
  * Tracks ingest **lag** and **dropped-message rate**; emits metrics.

* **Simulator (paper execution)**

  * Consumes `md.*` topics + `orders.in`.
  * Models market/limit/stop orders, queue priority (simple), slippage model, partial fills, rejects (e.g., price bands).
  * Emits `exec.reports`, `positions`, `pnl.stream`, `orders.out`.
  * Deterministic when run against recorded Kafka topics (replay).

* **Risk Engine (sync)**

  * Stateless gRPC/HTTP service invoked on order submit & on fills.
  * Enforces: max daily loss, per-symbol max position, max leverage, max order qty, trading windows, kill-switch.
  * On violation → blocks order, emits `risk.events`.

* **Strategy layer**

  * **Manual UI** (optional): small Streamlit/Next.js panel that writes `orders.in` and reads `positions`, `pnl.stream`.
  * **Programmatic strategies**: containerized workers that subscribe to `md.*`, publish to `orders.in`.

* **State & caching (Redis)**

  * Latest quote/bar per symbol, current positions, open orders, per-session limits, user session tokens.
  * Enables low-latency reads for UI & strategies without hitting DB.

* **Storage/ETL**

  * Real-time sink connectors to **TimescaleDB** (or ClickHouse) for:

    * Executions, orders, positions, PnL, risk events, ingest metrics.
  * Nightly compaction → **Parquet** in object storage for backtests.

* **Observability**

  * **Grafana** + Prometheus/OpenTelemetry:

    * Latency budgets, message rates, simulator fill stats, risk blocks.
    * PnL curves, exposure, drawdown, slippage histograms.
    * Data quality (out-of-order, gaps, outliers).
  * Alerts to Slack/Email on SLO breach (see §10).

# 4) Data flow (real-time)

1. Ingestor reads Alpaca → normalizes → publishes to Kafka (`md.*`).
2. Strategies read `md.*` → output `orders.in`.
3. Risk Engine validates order (sync call) → allow/deny.
4. Simulator consumes market data + allowed orders → emits:

   * Fills (`exec.reports`), **positions**, **pnl**, order updates.
5. Redis is updated for hot state; TimescaleDB receives durable facts.
6. Grafana queries Prometheus & TimescaleDB for dashboards/alerts.

# 5) Technology choices

* **Runtime:** Python/Go for Ingestor & Simulator; Go/Java ok for Kafka high throughput.
* **Streaming:** Kafka (with Schema Registry if Avro/Protobuf).
* **Cache/state:** Redis (clustered if needed).
* **DB:** TimescaleDB (SQL, time-series, easy Grafana), or ClickHouse for larger scale.
* **Metrics/Tracing:** Prometheus + OpenTelemetry → Grafana.
* **Packaging/Deploy:** Docker, Kubernetes, Helm; IaC via Terraform.
* **Secrets:** HashiCorp Vault / AWS Secrets Manager.
* **CI/CD:** GitHub Actions with canary deploys.

# 6) Latency & sizing targets (initial)

* End-to-end decision latency (tick → order placed): **< 150 ms** (paper).
* Ingest **p99** lag: **< 50 ms**; simulator fill calc **p99**: **< 10 ms**.
* Throughput (MVP): 50–200 msgs/s (retail scope, few symbols).
* Storage: 30 days hot (TimescaleDB), 1 year cold (Parquet/S3).
* Timezone handling: **Europe/Copenhagen** for user display; all server timestamps **UTC** with offset included.

# 7) Message & key schemas (suggested)

**Trades (Kafka `md.trades`)** — Avro / Protobuf or JSON:

```json
{
  "ts_event": "2025-09-05T08:15:09.123456Z",
  "symbol": "AAPL",
  "price": 229.34,
  "size": 100,
  "venue": "XNAS",
  "seq": 987654321,
  "source": "alpaca"
}
```

**Order submit (`orders.in`)**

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

**Execution report (`exec.reports`)**

```json
{
  "ts_exec": "2025-09-05T08:15:09.212Z",
  "cl_ord_id": "u123-20250905-0001",
  "exec_id": "e-000045",
  "fill_qty": 25,
  "fill_price": 229.20,
  "liquidity": "MAKER|TAKER",
  "cum_qty": 25,
  "leaves_qty": 25,
  "status": "PARTIAL_FILL",
  "slippage_bps": 3.1
}
```

**Redis keys (examples)**

* `md:quote:<symbol>` → latest quote JSON, TTL \~ 2–5s.
* `pos:<user_id>` → net positions per symbol.
* `risk:limits:<user_id>` → serialized limits (deltas on updates).
* `orders:open:<user_id>` → set of open cl\_ord\_ids.

# 8) Simulator details (execution model)

* **Price model:** Fill against last trade/quote with configurable:

  * Slippage: fixed bps, volatility-scaled, or order-book depth based.
  * Partial fill probability based on recent volume.
  * Rejects for crossed/marketable limits beyond price bands.
* **Determinism:** Use Kafka offsets + fixed PRNG seeds for replay.
* **Clocking:** Drive fills on `md.trades` events; timeout cancels (e.g., IOC).
* **Accounting:** FIFO lots, fees/commissions model, borrow fees (opt).

# 9) Risk model (MVP)

* Hard stop: **max daily loss** per user (e.g., −2% equity) → trade halt.
* Max position per symbol / notional; max leverage; max orders per minute.
* Trading session windows by market; pre-open bans; kill-switch topic.
* Pre-trade validation path: Strategy → Risk (sync) → Simulator.

# 10) Observability (Grafana dashboards)

* **Ingest & pipeline**

  * WS heartbeat, msg rate, p50/p90/p99 ingest lag, gap counters.
* **Execution quality**

  * Slippage (bps) distribution, partial fill rate, reject reasons.
* **PnL & exposure**

  * Real-time PnL by user/strategy, realized vs unrealized, VaR (approx).
* **Risk**

  * Blocks & limit breaches over time, per-user heatmap.
* **SLO alerts**

  * Ingest lag p99 > 250 ms (5 min), simulator p99 > 25 ms (5 min),
  * Data gaps > N seconds, risk engine errors > X/min,
  * Drawdown > threshold → notify.

# 11) Security & compliance

* OAuth/OIDC for user auth; per-user API keys for strategy apps.
* RBAC scopes: `read:md`, `write:orders`, `read:pnl`, `admin:risk`.
* Encrypt in transit (mTLS within cluster) and at rest (DB/object storage).
* Signed audit trail of `orders.in`/`exec.reports` for reproducibility.

# 12) Environments & CI/CD

* **Dev:** Local Kafka (Redpanda), Redis, TimescaleDB via docker-compose.
* **Staging:** Same topology, synthetic feed replayer.
* **Prod:** K8s (HPA on ingest/sim), multi-AZ Kafka, Redis Cluster, managed Postgres/Timescale.
* CI: lint, unit tests, contract tests (schema registry), load tests; blue/green deploys for sim/risk.

# 13) Backtesting & replay

* **Historical store** (Parquet) + **Kafka replay** service:

  * “Flight simulator” mode: push historical `md.*` topics at 1×/5× speed.
  * Deterministic PnL vs live rules; same risk & simulator codepaths.

# 14) Configuration knobs (per market)

* Symbols universe, bar aggregation windows, slippage function, commissions.
* Risk limits per user/strategy, max concurrent orders, trading hours (w/ DST).
* Data retention windows and sampling (downsample to 1m/5m for long-term).

# 15) Rollout plan (phased)

**Phase 1 (MVP, 1–2 weeks):**

* Ingestor → Kafka; Simulator with market/limit orders; Redis state.
* Minimal Grafana: ingest lag, PnL, positions, slippage.
* Single user, paper market, 5–10 symbols.

**Phase 2:**

* Risk engine (hard limits), Replay service, TimescaleDB sinks.
* Strategy SDK (Python) & manual Streamlit panel.

**Phase 3:**

* Advanced fills (depth-based), options/futures (if needed), multi-user RBAC,
* Alerting, canary deploys, auto-scaling, richer analytics.

---

# 16) Step-by-step execution guide

## Phase 0 — Setup your environment

1. **Provision local stack**

   * Use `docker-compose` with services: Kafka (or Redpanda), Redis, TimescaleDB, Prometheus, Grafana.
   * Ensure Schema Registry (if Avro/Protobuf).
2. **Clone bootstrap repo**

   * Include stubs for Ingestor, Simulator, Risk Engine, and configs.
   * Add Helm charts or Terraform skeletons for eventual cloud deploy.
3. **Set up monitoring**

   * Preload Grafana dashboards for ingest lag, simulator latency, and PnL.

---

## Phase 1 — Data ingestion (Alpaca → Kafka)

1. Generate Alpaca API keys (paper account).
2. Implement **Ingestor service**:

   * Subscribe to Alpaca WebSocket.
   * Normalize messages into `md.trades`, `md.quotes`, `md.bars`.
   * Publish into Kafka.
3. Verify with consumer tool (`kcat` or `confluent cli`) that data flows.
4. Add basic metrics: msg/sec, lag, error count → Prometheus.

---

## Phase 2 — Paper execution simulator

1. Implement **Simulator service**:

   * Consume `orders.in` + `md.trades`.
   * Apply slippage model + order matching.
   * Emit `exec.reports`, `positions`, `pnl.stream`.
2. Write unit tests for fills (market/limit, partial fills).
3. Push `positions` into Redis for low-latency state reads.
4. Stream results into TimescaleDB for persistence.

---

## Phase 3 — Risk engine

1. Build lightweight Risk Engine (REST/gRPC):

   * Validate order before sending to Simulator.
   * Rules: max position, daily loss cap, trading hours.
2. Connect it in sync path: Strategy → Risk → Simulator.
3. Emit `risk.events` into Kafka and DB.
4. Add Grafana panels for blocked trades, daily loss violations.

---

## Phase 4 — Strategies & interaction

1. **Manual trader UI (MVP)**:

   * Build a Streamlit app.
   * Buttons for Buy/Sell, display live PnL + positions.
   * Read from Redis (`pos:<user_id>`), write to Kafka `orders.in`.
2. **Strategy SDK (Python)**:

   * Template that subscribes to `md.*`, applies simple logic (e.g. VWAP pullback), outputs orders.
   * Packaged as Docker container for easy scaling.

---

## Phase 5 — Observability

1. Grafana dashboards:

   * **Ingest health**: lag, message rate.
   * **Execution quality**: slippage, fill ratios.
   * **Risk**: limits triggered, open positions.
   * **PnL**: real-time equity curve.
2. Alerts:

   * Slack/email on ingest lag > 250ms, risk breach, or DB lag.

---

## Phase 6 — Replay & backtest

1. Build **Replay service**:

   * Read historical Parquet/Kafka logs.
   * Push into `md.*` at configurable speed (1×, 5×).
2. Run strategies against replay data.
3. Compare deterministic fills + PnL to ensure reproducibility.

---

## Phase 7 — Deployment & scaling

1. Move stack to **Kubernetes**:

   * Deploy Kafka, Redis, TimescaleDB (managed or stateful sets).
   * Use Helm charts for Ingestor, Simulator, Risk, Strategy apps.
2. Configure CI/CD (GitHub Actions) with:

   * Unit + integration tests.
   * Schema compatibility checks.
   * Canary deployments.
3. Define SLOs and budgets:

   * p99 ingest lag < 100 ms, sim latency < 20 ms, uptime > 99.5%.

---

## Phase 8 — Extensions (optional, advanced)

* Add options/futures support.
* Enrich slippage model with L2 data.
* ML-based execution quality scoring.
* Reinforcement learning “ghost trader” to benchmark strategies.



