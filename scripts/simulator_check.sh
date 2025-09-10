#!/usr/bin/env bash
set -euo pipefail

# ------------------------------------------
# Config (override via env when calling)
# ------------------------------------------
DC="${DC:-docker compose -f infra/docker-compose.yaml}"

SIM_NAME="${SIM_NAME:-simulator}"
SIM_PORT="${SIM_PORT:-8089}"

ORDER_TOPIC="${ORDER_TOPIC:-orders.in}"
TRADES_TOPIC="${TRADES_TOPIC:-md.trades}"
EXEC_TOPIC="${EXEC_TOPIC:-exec.reports}"
POS_TOPIC="${POS_TOPIC:-positions}"
PNL_TOPIC="${PNL_TOPIC:-pnl.stream}"   # optional for MVP

SYMBOL="${SYMBOL:-AAPL}"
USER_ID="${USER_ID:-u_check}"
CL_ORD_ID="simcheck-$(date -u +%s)"
TS_CLIENT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# Always inject a synthetic trade to guarantee a recent market reference
# set INJECT_TRADE=0 to disable
INJECT_TRADE="${INJECT_TRADE:-1}"

# Retry loops (seconds / attempts)
RETRIES="${RETRIES:-6}"       # total attempts to find exec/pos
SLEEP_BETWEEN="${SLEEP_BETWEEN:-1}"

fail=0

# ------------------------------------------
# Helpers
# ------------------------------------------
logh() { echo; echo "🔎 $*"; }
ok()   { echo "✅ $*"; }
warn() { echo "⚠️  $*"; }
err()  { echo "❌ $*"; }

consume_last_n() {
  # $1=topic $2=count
  $DC exec redpanda rpk topic consume "$1" -n "$2" --offset end 2>/dev/null || true
}

produce_kv() {
  # $1=topic $2=key
  $DC exec -T redpanda rpk topic produce "$1" -k "$2"
}

# ------------------------------------------
# 1) Core services up
# ------------------------------------------
logh "Checking core service statuses..."
$DC ps redpanda || { err "redpanda not listed"; fail=1; }
$DC ps "$SIM_NAME" || { err "$SIM_NAME not listed"; fail=1; }
# ingestor optional
$DC ps ingestor >/dev/null 2>&1 && $DC ps ingestor || true

# ------------------------------------------
# 2) Simulator /health
# ------------------------------------------
logh "Checking simulator health (inside container)..."
HEALTH_JSON="$($DC exec "$SIM_NAME" sh -lc 'curl -fsS http://127.0.0.1:'"$SIM_PORT"'/health || true')"
if echo "$HEALTH_JSON" | grep -q '"status"[[:space:]]*:[[:space:]]*"ok"'; then
  ok "simulator health OK"
else
  err "simulator health endpoint failed"
  echo "   Response: ${HEALTH_JSON:-<empty>}"
  fail=1
fi

# ------------------------------------------
# 3) md.trades exists
# ------------------------------------------
logh "Verifying Kafka topics existence..."
if $DC exec redpanda rpk topic list | grep -E -q "^${TRADES_TOPIC}\b"; then
  ok "required market data topic present: $TRADES_TOPIC"
else
  err "missing topic: $TRADES_TOPIC"
  fail=1
fi

# ------------------------------------------
# 4) Sample trades (best-effort)
# ------------------------------------------
logh "Sampling market data (last few messages from $TRADES_TOPIC)..."
consume_last_n "$TRADES_TOPIC" 3

# ------------------------------------------
# 5) Ensure a fresh trade (inject synthetic by default)
# ------------------------------------------
if [ "$INJECT_TRADE" = "1" ]; then
  logh "Injecting a synthetic trade for $SYMBOL to guarantee a recent reference..."
  TS_NOW="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  PRICE="${PRICE:-100.00}"
  SYN_TRADE=$(printf \
  '{"t":"t","symbol":"%s","ts":"%s","price":%.2f,"size":50,"id":999999,"conditions":["@"],"tape":"C"}' \
  "$SYMBOL" "$TS_NOW" "$PRICE")

  printf '%s\n' "$SYN_TRADE" | produce_kv "$TRADES_TOPIC" "$SYMBOL" >/dev/null \
    && ok "synthetic trade produced" \
    || { err "failed to inject synthetic trade"; fail=1; }
else
  logh "Skipping synthetic trade injection (INJECT_TRADE=0)"
fi

# ------------------------------------------
# 6) Smoke test: send MARKET order and expect exec + position
# ------------------------------------------
logh "Smoke test: produce a MARKET order to $ORDER_TOPIC and verify a fill..."
ORDER_JSON=$(printf \
'{"ts_client":"%s","cl_ord_id":"%s","user_id":"%s","symbol":"%s","side":"BUY","type":"MARKET","qty":3,"time_in_force":"DAY","strategy_tag":"simulator_check"}' \
"$TS_CLIENT" "$CL_ORD_ID" "$USER_ID" "$SYMBOL")

printf '%s\n' "$ORDER_JSON" | produce_kv "$ORDER_TOPIC" "$CL_ORD_ID" >/dev/null \
  && ok "order produced (cl_ord_id=$CL_ORD_ID)" \
  || { err "failed to produce order"; fail=1; }

# ------------------------------------------
# 7) Look for exec report (bounded reads; no unsupported flags)
# ------------------------------------------
logh "Looking for matching exec report in $EXEC_TOPIC..."
found_exec=0
for _ in $(seq 1 "$RETRIES"); do
  if consume_last_n "$EXEC_TOPIC" 200 | grep -Fq "$CL_ORD_ID"; then
    found_exec=1
    break
  fi
  sleep "$SLEEP_BETWEEN"
done
if [ "$found_exec" -eq 1 ]; then
  ok "execution report found for $CL_ORD_ID"
else
  err "no exec report yet for $CL_ORD_ID (ensure simulator is running and trades exist for $SYMBOL)"
  fail=1
fi

# ------------------------------------------
# 8) Look for position update (bounded reads)
# ------------------------------------------
logh "Checking updated position in $POS_TOPIC..."
found_pos=0
for _ in $(seq 1 "$RETRIES"); do
  if consume_last_n "$POS_TOPIC" 200 \
      | grep -F "\"user_id\": \"$USER_ID\"" \
      | grep -Fq "\"symbol\": \"$SYMBOL\""; then
    found_pos=1
    break
  fi
  sleep "$SLEEP_BETWEEN"
done
if [ "$found_pos" -eq 1 ]; then
  ok "position update observed for user=$USER_ID symbol=$SYMBOL"
else
  err "no position event observed"
  fail=1
fi

# ------------------------------------------
# 9) Re-check topics after flow
# ------------------------------------------
logh "Re-checking topics now that data flowed..."
for t in "$ORDER_TOPIC" "$EXEC_TOPIC" "$POS_TOPIC"; do
  if $DC exec redpanda rpk topic list | grep -E -q "^${t}\b"; then
    ok "$t present"
  else
    err "$t missing"
    fail=1
  fi
done

# ------------------------------------------
# Done
# ------------------------------------------
if [ "$fail" -ne 0 ]; then
  echo "🚨 Some simulator checks failed"
  exit 1
fi
echo "🎉 Simulator checks passed"


