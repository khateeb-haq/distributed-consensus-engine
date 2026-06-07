#!/usr/bin/env bash
# Simple chaos script using Toxiproxy HTTP API
TOXI_HOST=${TOXI_HOST:-localhost:8474}

echo "Creating proxies for node ports..."
for PORT in 8001 8002 8003 8004 8005 8006; do
  PROXY_NAME="p$PORT"
  # remove any existing proxy before creating it
  curl -s -X DELETE http://$TOXI_HOST/proxies/$PROXY_NAME > /dev/null 2>&1 || true
  curl -s -X POST http://$TOXI_HOST/proxies -H 'Content-Type: application/json' -d \
    "{\"name\":\"$PROXY_NAME\",\"listen\":\"0.0.0.0:$PORT\",\"upstream\":\"node$(($PORT-8000)):$(($PORT))\"}" > /dev/null 2>&1 || true
done

echo "Adding latency toxic to proxy p8003 (simulate network delay)"
curl -s -X POST http://$TOXI_HOST/proxies/p8003/toxics -d '{"name":"latency_down","type":"latency","stream":"downstream","attributes":{"latency":200,"jitter":50}}'

echo "Cutting connection to node6 (simulate partition)"
curl -s -X POST http://$TOXI_HOST/proxies/p8006/toxics -d '{"name":"limit_down","type":"limit_data","stream":"downstream","attributes":{"rate":0}}'
curl -s -X POST http://$TOXI_HOST/proxies/p8006/toxics -d '{"name":"limit_up","type":"limit_data","stream":"upstream","attributes":{"rate":0}}'

echo "Chaos injected. Sleep 30s then remove toxics."
sleep 30

curl -s -X DELETE http://$TOXI_HOST/proxies/p8003/toxics/latency_down || true
curl -s -X DELETE http://$TOXI_HOST/proxies/p8006/toxics/limit_down || true
curl -s -X DELETE http://$TOXI_HOST/proxies/p8006/toxics/limit_up || true

echo "Chaos cleared."