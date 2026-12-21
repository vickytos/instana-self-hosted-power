#!/usr/bin/env bash
# =============================================================================
# Genera los custom-values.yaml para Instana Self-Hosted Custom Edition
# sobre OpenShift Single Node (SNO) en IBM Power (ppc64le) - perfil "demo".
#
# Uso: copiar este script a la carpeta deploy/ del repo
#      https://github.com/instana/self-hosted-custom-edition-setup
#      y ejecutarlo con bash 5:   /opt/homebrew/bin/bash ./crear-custom-values.sh
#
# Incluye las correcciones encontradas en la instalación real (ver README).
# =============================================================================
set -euo pipefail

# ---- Ajusta estas variables a tu ambiente ----------------------------------
SC="lvms-vg1"                                   # StorageClass (LVMS)
BASE_DOMAIN="instana.apps.sno.power.lab"        # Dominio de la UI de Instana
AGENT_HOST="agent.${BASE_DOMAIN}"               # Endpoint de agentes
OTLP_GRPC_HOST="otlp-grpc.${BASE_DOMAIN}"       # Endpoint OTLP gRPC (opcional)
OTLP_HTTP_HOST="otlp-http.${BASE_DOMAIN}"       # Endpoint OTLP HTTP (opcional)
ADMIN_USER="admin@instana.local"
# ----------------------------------------------------------------------------

cd "$(dirname "$0")/values"
mkdir -p elasticsearch kafka postgres cassandra clickhouse beeinstana core unit

# ---------------- Elasticsearch ----------------
cat > elasticsearch/custom-values.yaml <<EOF
# Power: el tag por defecto del repo (8.19.8_v0.29.0) NO existía en el registro.
# Se usa el tag validado en POWER.md.
image:
  tag: "8.19.13_v0.40.0"
version: 8.19.13
nodeSets:
  - name: default
    count: 1                      # SNO (default 3)
    containerName: "elasticsearch"
    config:
      node.roles: [master, ingest, data]
      node.store.allow_mmap: false
      search.max_buckets: 300000
      xpack.ml.enabled: false     # Power: Machine Learning de Elastic no corre en ppc64le
    resources:
      requests: {cpu: "2000m", memory: "8Gi"}
      limits: {memory: "8Gi"}
    securityContext: {}
    storageClassName: "$SC"
    volume:
      resources:
        requests:
          storage: 100Gi          # perfil demo (default 500Gi)
EOF

# ---------------- Kafka ----------------
cat > kafka/custom-values.yaml <<EOF
replicas:
  kafka: 1                        # SNO (default 3)
  controller: 1                   # SNO (default 3)
storage:
  size:
    kafka: 30Gi                   # perfil demo (default 500Gi)
    controller: 10Gi              # perfil demo (default 50Gi)
config:
  kafka:                          # con 1 broker, toda la replicación debe ser 1
    offsets.topic.replication.factor: 1
    transaction.state.log.replication.factor: 1
    transaction.state.log.min.isr: 1
    default.replication.factor: 1
    min.insync.replicas: 1
EOF

# ---------------- Postgres ----------------
cat > postgres/custom-values.yaml <<EOF
instances: 1                      # SNO (default 3)
storage:
  size: 20Gi                      # perfil demo (default 50Gi)
EOF

# ---------------- Cassandra ----------------
cat > cassandra/custom-values.yaml <<EOF
# Power: el tag por defecto (4.1.8_v0.35.0) SÍ tiene imagen ppc64le pero truena
# con "Missing Epoll netty libraries" (CrashLoopBackOff). Usar el de POWER.md.
image:
  tag: "4.1.8_v0.32.0"
size: 1                           # SNO (default 3)
storageClassName: "$SC"
storage: 150Gi                    # perfil demo (default 500Gi)
EOF

# ---------------- ClickHouse ----------------
cat > clickhouse/custom-values.yaml <<EOF
# Power: imagen validada en POWER.md (repositorio clickhouse-openssl).
image:
  repository: clickhouse-openssl
  tag: "25.8.13.1-1-lts-ibm"
clickhouse:
  clusters:
    layout:
      replicasCount: 1            # SNO (default 2). OJO: ajustar hosts en core (ver abajo)
  volumeClaimTemplates:
    dataStorageClassName: "$SC"
    dataStorage: "400Gi"          # perfil demo (default 500Gi)
    logStorageClassName: "$SC"
    logStorage: "50Gi"
    coldStorageClassName: "$SC"
    coldStorage: "50Gi"           # perfil demo (default 100Gi)
keeper:
  clusters:
    layout:
      replicasCount: 1            # SNO (default 3)
  volumeClaimTemplates:
    logStorageClassName: "$SC"
    logStorage: "10Gi"
    snapshotStorageClassName: "$SC"
    snapshotStorage: "10Gi"
EOF

# ---------------- BeeInstana ----------------
cat > beeinstana/custom-values.yaml <<EOF
# Power: aggregator/ingestor v1.85.108 del repo NO existían en el registro.
# Se usan los tags de POWER.md.
aggregator:
  image:
    tag: v1.164.3-release
  mirrors: 1                      # SNO (default 2)
  shards: 1
  volumes:
    live:
      size: 150Gi                 # perfil demo (default 500Gi)
      storageClass: "$SC"
ingestor:
  image:
    tag: v1.164.3-release
EOF

# ---------------- Core ----------------
cat > core/custom-values.yaml <<EOF
baseDomain: "$BASE_DOMAIN"
acceptors:
  agent:
    host: "$AGENT_HOST"
    port: 443
  otlp:                           # opcional: para colectores OpenTelemetry
    grpc:
      host: "$OTLP_GRPC_HOST"
      port: 443
    http:
      host: "$OTLP_HTTP_HOST"
      port: 443
gatewayConfig:
  enabled: true
  gateway:
    replicas: 1                   # SNO (default 2)
storageConfigs:
  rawSpans:                       # detalle de trazas (directorio "objects")
    pvcConfig:
      accessModes: [ReadWriteOnce] # en SNO basta RWO: todos los pods están en el mismo nodo
      resources:
        requests:
          storage: 250Gi
      storageClassName: "$SC"
  eumSourceMaps:                  # OBLIGATORIO: sin esto js-stack-trace-translator
    pvcConfig:                    # intenta usar S3 y queda en CrashLoopBackOff
      accessModes: [ReadWriteOnce]
      resources:
        requests:
          storage: 10Gi
      storageClassName: "$SC"
datastores:
  clickhouse:
    hosts:                        # 1 sola réplica (el default apunta a -0-0 y -0-1)
      - "chi-clickhouse-local-0-0.instana-clickhouse.svc"
EOF

# ---------------- Unit ----------------
read -r -s -p "Contraseña para el admin de Instana ($ADMIN_USER): " PW; echo
cat > unit/custom-values.yaml <<EOF
initialAdminUser: $ADMIN_USER
initialAdminPassword: "$PW"
resourceProfile: medium
EOF
chmod 600 unit/custom-values.yaml
unset PW

echo "Listo. Archivos creados:"; ls -1 */custom-values.yaml
echo "Recuerda: NO subas unit/custom-values.yaml ni config.env a Git."
