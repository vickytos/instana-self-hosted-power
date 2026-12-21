#!/usr/bin/env bash
# =============================================================================
# Verifica contra el registro de Instana que cada imagen exista y tenga
# versión ppc64le. Solo lee manifiestos; no descarga imágenes.
# Uso (desde deploy/, con config.env ya llenado):
#   /opt/homebrew/bin/bash ./verificar-imagenes.sh
# OJO: que una imagen tenga ppc64le NO garantiza que funcione en Power
#      (ver el caso de Cassandra en el README).
# =============================================================================
set -uo pipefail
source ./config.env
AUTH=$(mktemp); chmod 600 "$AUTH"; trap 'rm -f "$AUTH"' EXIT
printf '{"auths":{"artifact-public.instana.io":{"auth":"%s"}}}' \
  "$(printf '_:%s' "$DOWNLOAD_KEY" | base64 | tr -d '\n')" > "$AUTH"
R=artifact-public.instana.io

revisa() {
  if oc image info --show-multiarch -a "$AUTH" "$R/$1" 2>/dev/null | grep -q "ppc64le"; then
    echo "✅ ppc64le        $1"
  elif oc image info -a "$AUTH" "$R/$1" >/dev/null 2>&1; then
    echo "❌ sin ppc64le    $1"
  else
    echo "⚠️  no existe/sin acceso  $1"
  fi
}

echo "===== Imágenes usadas en esta guía ====="
revisa self-hosted-images/3rd-party/operator/elasticsearch:3.3.1_v0.32.0
revisa self-hosted-images/3rd-party/datastore/elasticsearch:8.19.13_v0.40.0
revisa self-hosted-images/3rd-party/operator/strimzi:1.0.1_v0.33.0
revisa self-hosted-images/3rd-party/datastore/kafka:1.0.1-kafka-4.1.2_v0.37.0
revisa self-hosted-images/3rd-party/operator/cloudnative-pg:v1.30.0_v0.37.0
revisa self-hosted-images/3rd-party/datastore/cnpg-containers:15_v0.42.0
revisa self-hosted-images/3rd-party/operator/cass-operator:1.26.0_v0.34.0
revisa self-hosted-images/3rd-party/datastore/cassandra:4.1.8_v0.32.0
revisa self-hosted-images/3rd-party/datastore/system-logger:1.26.0_v0.19.0
revisa self-hosted-images/3rd-party/datastore/k8ssandra-client:0.8.3_v0.27.0
revisa clickhouse-operator:v1.2.29
revisa clickhouse-openssl:25.8.13.1-1-lts-ibm
revisa beeinstana/operator:v1.116.0
revisa beeinstana/monconfig:v2.56.0
revisa beeinstana/aggregator:v1.164.3-release
revisa beeinstana/ingestor:v1.164.3-release
