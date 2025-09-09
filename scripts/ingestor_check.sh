#!/usr/bin/env bash
set -euo pipefail

DC="docker compose -f infra/docker-compose.yaml"
fail=0

echo "🔎 Checking core service statuses..."
$DC ps redpanda || { echo "❌ redpanda not listed"; fail=1; }
$DC ps ingestor || { echo "❌ ingestor not listed"; fail=1; }
$DC ps prometheus >/dev/null 2>&1 && $DC ps prometheus || true
$DC ps grafana >/dev/null 2>&1 && $DC ps grafana || true
echo

echo "🔎 Checking ingestor health (inside container)..."
if $DC exec ingestor curl -fsS http://127.0.0.1:8088/health | grep -q '"status": "ok"'; then
  echo "✅ health OK"
else
  echo "❌ health endpoint failed"; fail=1
fi
echo

echo "🔎 Checking metrics endpoint..."
if $DC exec ingestor curl -fsS http://127.0.0.1:9108/metrics | grep -q ingestor_messages_out_total; then
  echo "✅ ingestor metrics exposed"
else
  echo "⚠️ metrics endpoint reachable but no ingestor_* counters yet"
fi
echo

echo "🔎 Verifying Kafka topics..."
if $DC exec redpanda rpk topic list | grep -E 'md\.trades|md\.quotes|md\.bars-1s' >/dev/null; then
  echo "✅ md.* topics present"
else
  echo "❌ md.* topics missing"; fail=1
fi
echo

echo "🔎 Sampling messages..."
for t in md.trades md.quotes md.bars-1s; do
  echo "→ $t"
  if $DC exec redpanda rpk topic consume $t -n 3 >/tmp/sample.$$ 2>/dev/null; then
    cat /tmp/sample.$$
  else
    echo "❌ no messages from $t"; fail=1
  fi
  echo
done

echo "🔎 Checking ingestor config..."
$DC exec ingestor sh -lc 'python - <<PY
from ingestor.config import Cfg
c = Cfg.load()
print("URL:", c.alpaca.ws_url.format(feed=c.alpaca.data_feed))
print("Feed:", c.alpaca.data_feed)
print("Subs:", c.alpaca.subscribe)
print("Symbols:", c.symbols)
PY'
echo

if [ "$fail" -eq 0 ]; then
  echo "🎉 All checks passed"
else
  echo "🚨 Some checks failed"
  exit 1
fi
