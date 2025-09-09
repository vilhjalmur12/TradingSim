
# Ingestor — Architecture & Design

**Status:** MVP (Phase 1)  
**Role:** Stream real-time market data from **Alpaca WebSocket** into **Kafka (Redpanda)** with normalized JSON payloads, health/metrics, and resilient reconnects.

---

## 1) Goals & scope

- **Primary goal:** Reliable, low-latency ingestion of trades, quotes, and 1-second bars from Alpaca into `md.*` Kafka topics.
- **MVP scope:** equities feed (`iex`), JSON payloads, delivery metrics, containerized runtime, local dev + Docker.
- **Out-of-scope (for now):** Avro/Schema Registry enforcement, crypto feed, historical replay, advanced DQ rules.

---

## 2) System context


┌───────────────┐      WebSocket        ┌───────────┐      Kafka topics
│  Alpaca V2    ├──────────────────────►│ Ingestor  ├───────────────────────────┐
│  (iex/sip)    │                       │ (this)    │                           │
└───────────────┘                       └─────┬─────┘                           │
│                                 │
Prometheus/HTTP                            │
9108 (/metrics)                             │
8088 (/health)                              │
│                                 │
▼                                 ▼
┌─────────┐                   ┌─────────────────────┐
│Prometheus│◄─────────────────│   Redpanda Console  │
└─────────┘                   └─────────────────────┘


**Produced topics (dev defaults):**  
- `md.trades`, `md.quotes`, `md.bars-1s`

---

## 3) High-level design

### 3.1 Components

- **WebSocket Client (`alpaca_ws.py`)**
  - Opens WS to `wss://stream.data.alpaca.markets/v2/{feed}`.
  - Sends `{"action":"auth", ...}` then **waits for** `{"T":"success","msg":"authenticated"}`.
  - Sends a single subscribe frame: `{"action":"subscribe","trades":[...],"quotes":[...],"bars":[...]}`.
  - Handles reconnects with exponential backoff; exposes basic lag metric when available.

- **Normalizers (`schemas.py`)**
  - Map Alpaca’s compact keys to canonical JSON:
    - **Trade**: `{t:"t", symbol, ts, price, size, id, conditions[], tape}`
    - **Quote**: `{t:"q", symbol, ts, bid_px, bid_sz, ask_px, ask_sz, condition, tape}`
    - **Bar**:   `{t:"b", symbol, ts, o, h, l, c, v, n}`

- **Kafka Producer (`producer.py`)**
  - `confluent-kafka` with idempotence, compression, delivery callbacks.
  - Background `poll()` task to drain callbacks; `flush()` on shutdown.

- **Service entrypoint (`main.py`)**
  - Loads config, starts Prometheus metrics, starts `/health` server via `aiohttp`.
  - Spins WebSocket run loop + Kafka poller; graceful cancellation & flush.

- **Config loader (`config.py`)**
  - Reads from env and optional `symbols.yaml`.
  - Topic names are env-overridable; defaults align to `md.*`.

- **Telemetry (`metrics.py`)**
  - Counters for produced/dropped, WS events, optional client lag, and build info.

### 3.2 Key flows (ASCII sequence)

**Startup / subscribe**


App            WS Server
\|  connect ------------------------>  |
\|  send(auth) --------------------->  |
\|  recv(success\:authenticated) <----- |
\|  send(subscribe: trades/quotes/bars)|
\|  recv(subscription) <-------------- |
\|  recv(t/q/b messages) <------------ |
\|  normalize + produce to Kafka       |



**Reconnect (failure path)**


WS error/close -> backoff (expo) -> reconnect -> re-auth -> re-subscribe


---

## 4) Configuration

### 4.1 Environment variables (core)

| Variable | Default | Purpose |
|---|---|---|
| `ALPACA_API_KEY` / `ALPACA_API_SECRET` | — | WS auth |
| `ALPACA_DATA_FEED` | `iex` | Alpaca equities feed; use `sip` if entitled |
| `ALPACA_WS_URL` | `wss://stream.data.alpaca.markets/v2/{feed}` | WS URL template |
| `ALPACA_SUBSCRIBE` | `trades,quotes,bars` | Comma list of channels |
| `SYMBOLS_CSV` | — | CSV symbols (overrides YAML) |
| `SYMBOLS_YAML` | `/app/config/symbols.yaml` | Path to YAML containing `symbols:` (or legacy `equities:`) |

**Kafka**

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `redpanda:9092` | Broker(s) |
| `KAFKA_CLIENT_ID` | `ingestor` | Producer client id |
| `KAFKA_COMPRESSION` | `zstd` | Compression |
| `KAFKA_ACKS` | `all` | Durability |
| `KAFKA_LINGER_MS` | `20` | Batching |
| `KAFKA_BATCH_SIZE` | `131072` | Buffer sizing |
| `KAFKA_MAX_IN_FLIGHT` | `1` | With idempotence |

**Topics (overrides)**

| Variable | Default |
|---|---|
| `TOPIC_TRADES` | `md.trades` |
| `TOPIC_QUOTES` | `md.quotes` |
| `TOPIC_BARS`   | `md.bars-1s` |

**Telemetry & runtime**

| Variable | Default |
|---|---|
| `METRICS_PORT` | `9108` |
| `HEALTHCHECK_PORT` | `8088` |
| `LOG_LEVEL` | `INFO` |
| `APP_VERSION` | `dev` |

**Schema Registry (future)**

| Variable | Default |
|---|---|
| `SCHEMA_REGISTRY_URL` | `http://redpanda:8081` |
| `ENABLE_AVRO` | `false` |

---

## 5) Data model & schemas

- **Message keys:** `symbol` used as Kafka key to improve partition locality.
- **Payload format:** JSON (UTF-8), one record per event.
- **Timestamps:** Pass through from provider (`ts`, RFC3339/epoch ns per feed). Server time used only for metrics/logging.

> **Upgrade path:** When switching to Avro/Protobuf:
> - Fix schemas in SR; map JSON fields 1:1.
> - Enable Avro flag; swap `produce_json` with Avro serializer.

---

## 6) Reliability & resilience

- **WS reconnects:** `backoff.expo` on network/WS exceptions; metrics count reconnects and errors.
- **Auth/subscribe discipline:** subscribe only after `authenticated`.
- **Kafka delivery:** use idempotence + `acks=all`; delivery callbacks report success/fail; producer flushed on shutdown.
- **Graceful shutdown:** SIGINT/SIGTERM signal → cancel tasks → `flush()`; avoid message loss.
- **Backpressure:** bounded by producer buffers; dropped-message counter increments on buffer overflow.

---

## 7) Observability

### 7.1 Metrics (Prometheus)

- `ingestor_messages_out_total{topic}` — successful deliveries (from delivery callbacks)
- `ingestor_messages_dropped_total{reason=delivery_error|kafka_buffer}` — drops
- `ingestor_ws_events_total{event=connected|auth_ok|subscribed|ws_error|reconnect}` — WS lifecycle
- `ingestor_ws_client_lag_seconds` — optional heartbeat lag, if provided
- `ingestor_build_info{version}` — set to `1` at startup

**Process/runtime (stdlib exporter):** `python_*`, `process_*` already exposed.

### 7.2 Health

- `/health` returns `{"status":"ok"}` when the process is up (readiness). Note this is not a deep dependency check.

### 7.3 Logging

- `basicConfig` text logs with module tag.
- Notable lines: *metrics listening*, *connected*, *auth_ok*, *subscribed*.

---

## 8) Performance & sizing (initial targets)

- **Latency (WS→Kafka)**: best-effort low milliseconds; depends on network & batching.
- **Throughput**: 50–200 msg/s (retail symbol set) on dev hardware.
- **Batching**: small linger (20 ms) to trade latency vs efficiency.
- **Partitions**: dev `3`; adjust per throughput needs (keyed by symbol).

---

## 9) Security considerations

- **Secrets** in `config/ingestor.env` (do not commit secrets).
- **Transport**: WS is TLS; Kafka intra-cluster is local/dev (no TLS in MVP).
- **Future**: mTLS for Kafka, sidecar secret managers, read-only runtime user.

---

## 10) Deployment model

- **Container:** `python:3.11-slim` + Poetry; minimal OS deps (`ca-certificates`, `curl`, `tzdata`).
- **Compose:** service on `tradingnet`, depends on `redpanda`, `prometheus`. Healthcheck curls `/health` **inside** container.
- **Ports:** metrics/health needn’t be host-published; Prometheus scrapes `ingestor:9108` via service DNS.

---

## 11) Developer workflow

- **Install (local):** `make ingestor.install` (Python 3.11 + Poetry required).
- **Run (local):** `make ingestor.run` (exports `config/ingestor.env` & uses `config/symbols.yaml`).
- **Test:** `make ingestor.test`.
- **Docker:** `make ingestor.build && make ingestor.up && make ingestor.check`.

---

## 12) Failure modes & runbook

| Symptom | Likely cause | Action |
|---|---|---|
| WS closes immediately (`1000; no close frame`) | auth/subscribe order; wrong feed; invalid symbols | Ensure we **wait for** `authenticated` before subscribe; set `ALPACA_DATA_FEED=iex`; verify `symbols`. |
| No messages in topics | Not subscribed/empty symbol set; Kafka unreachable | Check logs for `subscribed`; run `make ingestor.check`; verify `KAFKA_BOOTSTRAP_SERVERS`. |
| Metrics show no `ingestor_*` | No deliveries yet | After traffic, `ingestor_messages_out_total` increments. |
| Buffer errors in Kafka | Producer buffer full | Increase batch/linger cautiously or reduce symbols. |
| Host cannot curl `/health` | Ports not published | Either exec curl **inside** container, or add `ports: "8088:8088"` (optional). |

**Useful commands**

```bash
# inside compose
docker compose -f infra/docker-compose.yaml exec redpanda rpk topic list
docker compose -f infra/docker-compose.yaml exec redpanda rpk topic consume md.trades -n 5
docker compose -f infra/docker-compose.yaml exec ingestor curl -fsS http://127.0.0.1:8088/health
docker compose -f infra/docker-compose.yaml logs -f ingestor
```

---

## 13) Extensibility roadmap

* **Avro/Protobuf**: enable SR URL (`redpanda:8081`), add serializers, enforce schemas.
* **Additional channels**: status events, depth/LOB (new schemas + topics).
* **Data quality**: gap/out-of-order counters, per-symbol lag histogram.
* **OpenTelemetry**: spans for WS receive → Kafka produce; exporter to OTLP.
* **Backfill/replay**: replayer service to push historical into `md.*`.

---

## 14) Acceptance criteria (MVP)

* Ingestor container reaches **healthy** state; `/health` returns 200.
* `md.trades`, `md.quotes`, `md.bars-1s` exist and receive messages.
* Prometheus scrapes `ingestor:9108`; `ingestor_ws_events_total{event="subscribed"}` > 0.
* Unit tests pass locally: `make ingestor.test`.
* `make ingestor.check` reports success end-to-end.

---

## 15) Appendix — Config file examples

**`config/ingestor.env`**

```env
ALPACA_API_KEY=...
ALPACA_API_SECRET=...
ALPACA_DATA_FEED=iex
ALPACA_SUBSCRIBE=trades,quotes,bars
KAFKA_BOOTSTRAP_SERVERS=redpanda:9092
# Topic overrides (optional)
# TOPIC_TRADES=market.trades.v1
# TOPIC_QUOTES=market.quotes.v1
# TOPIC_BARS=market.bars.v1
```

**`config/symbols.yaml`**

```yaml
symbols:
  - AAPL
  - MSFT
  - TSLA
```

---

**Owner:** Trading / Ingestor
**Last updated:** 2025-09-09

```
```
