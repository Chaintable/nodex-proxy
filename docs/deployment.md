# Deployment Guide

English | [中文](deployment_cn.md)

This guide covers deploying nodex-proxy in various environments: bare-metal, Docker, Docker Compose, and Kubernetes.

## Table of Contents

- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Deployment Options](#deployment-options)
  - [1. Bare-Metal (Build from Source)](#1-bare-metal-build-from-source)
  - [2. Docker](#2-docker)
  - [3. Docker Compose](#3-docker-compose)
  - [4. Kubernetes](#4-kubernetes)
- [Port Reference](#port-reference)
- [Monitoring](#monitoring)
- [etcd Service Discovery](#etcd-service-discovery)
- [Production Tuning](#production-tuning)

## Prerequisites

| Component | Version | Required |
|-----------|---------|----------|
| Go | 1.26+ | Bare-metal only |
| Docker | 20.10+ | Docker / Compose / K8s |
| docker-compose | v2+ | Compose only |
| kubectl | 1.24+ | K8s only |
| etcd | v3.5+ | All deployments |

## Configuration

nodex-proxy reads a YAML configuration file at startup. See [config/config.example.yaml](../config/config.example.yaml) for a full example.

### Top-Level Launch Configuration

The launch configuration is passed via CLI flags or the outer YAML wrapper:

```yaml
listen: "8663"                 # RPC server listen port
metric_listen: "8664"          # Prometheus metrics port
admin_listen: "127.0.0.1:8665" # Management API and pprof (no auth, loopback only)
tls:                           # optional HTTPS listener next to listen
  listen: "8443"               # omit the tls block to disable
  cert_file: "/etc/tls/tls.crt"
  key_file: "/etc/tls/tls.key"
etcd_endpoints:                # etcd cluster endpoints
  - "http://etcd1:2379"
  - "http://etcd2:2379"
  - "http://etcd3:2379"
log_level: "info"              # debug, info, warn, error
usage:                         # optional usage reporting (AWS MSK IAM over TLS)
  kafka_brokers:               # omit or leave empty to disable
    - "b-1.example.kafka.ap-northeast-1.amazonaws.com:9098"
  kafka_topic: "leafage-usage"
  report_interval: 5s
  # aws_region: "ap-northeast-1" # optional when AWS_REGION is set or MSK broker hostnames are used
proxy_config:                  # proxy configuration (see config.example.yaml)
  ...
```

Set `tls.listen` to also serve `/status` and JSON-RPC over HTTPS (TLS 1.3) on a second port; `listen` keeps serving plain HTTP. The certificate and key are read from `tls.cert_file` and `tls.key_file`, and read again every 5 minutes, so a renewed certificate is served without a restart. A reload that fails keeps the previous certificate and increments `jrpcx_tls_cert_reload_errors_total`. Clients are not asked for a certificate, and connections to nodes stay plain HTTP. In Kubernetes, mount the certificate Secret as a volume: an updated Secret reaches the files without a pod restart.

When `usage.kafka_brokers` is non-empty, RPC duration is aggregated in memory
by `client-id` for service `leafage` and resource type `read`, then written to
`usage.kafka_topic`. A batch is flushed when 10,000 aggregation keys accumulate
or `usage.report_interval` elapses (default `5s`). Missing or blank client IDs
are reported as `unknown`; `usage` is the aggregated duration in milliseconds
with a minimum value of `1`.
`jrpcx_usage_aggregation_keys` exposes the current in-memory key count,
including batches being written. Usage
delivery is best-effort; graceful shutdown sends the final batch, while process
crashes and Kafka failures may lose data. The topic must already exist.

### CLI Flags

| Flag | Description | Priority |
|------|-------------|----------|
| `-config` | Path to YAML configuration file | Required |
| `-listen` | Override RPC listen port (e.g. `8663`) | Overrides config file |

## Deployment Options

### 1. Bare-Metal (Build from Source)

#### Build

```bash
git clone https://github.com/Chaintable/nodex-proxy.git
cd nodex-proxy
go build -o node-proxy ./cmd/proxy
```

#### Run

```bash
./node-proxy -config config/config.example.yaml -listen 8663
```

#### Systemd Service (Production)

Create `/etc/systemd/system/nodex-proxy.service`:

```ini
[Unit]
Description=nodex-proxy JSON-RPC Proxy
After=network.target etcd.service
Wants=network-online.target

[Service]
Type=simple
User=nodex
Group=nodex
WorkingDirectory=/opt/nodex-proxy
ExecStart=/opt/nodex-proxy/node-proxy -config /opt/nodex-proxy/config.yaml -listen 8663
Restart=on-failure
RestartSec=5
LimitNOFILE=65535

# Security hardening
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/opt/nodex-proxy

[Install]
WantedBy=multi-user.target
```

Enable and start:

```bash
sudo systemctl daemon-reload
sudo systemctl enable nodex-proxy
sudo systemctl start nodex-proxy
sudo systemctl status nodex-proxy
```

View logs:

```bash
journalctl -u nodex-proxy -f
```

### 2. Docker

#### Build Image

The Dockerfile uses a two-stage build (golang:1.26-bookworm → ubuntu:24.04):

```bash
docker build -t nodex-proxy:latest .
```

#### Run Container

```bash
docker run -d \
  --name nodex-proxy \
  --restart unless-stopped \
  -p 8663:8663 \
  -p 8664:8664 \
  -v $(pwd)/config.yaml:/app/config.yaml:ro \
  nodex-proxy:latest \
  -config /app/config.yaml
```

> **Note:** Make sure the `etcd_endpoints` in your config.yaml are reachable from within the container. Use `host.docker.internal` or a Docker network to connect to etcd.

### 3. Docker Compose

Create a `docker-compose.yaml` in the project root with nodex-proxy and a 3-node etcd cluster:

```yaml
version: "3.8"

services:
  etcd1:
    image: quay.io/coreos/etcd:v3.5.17
    command:
      - etcd
      - --name=etcd1
      - --data-dir=/etcd-data
      - --listen-client-urls=http://0.0.0.0:2379
      - --advertise-client-urls=http://etcd1:2379
      - --listen-peer-urls=http://0.0.0.0:2380
      - --initial-advertise-peer-urls=http://etcd1:2380
      - --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380
      - --initial-cluster-state=new
    volumes:
      - etcd1-data:/etcd-data
    networks:
      - nodex-net

  etcd2:
    image: quay.io/coreos/etcd:v3.5.17
    command:
      - etcd
      - --name=etcd2
      - --data-dir=/etcd-data
      - --listen-client-urls=http://0.0.0.0:2379
      - --advertise-client-urls=http://etcd2:2379
      - --listen-peer-urls=http://0.0.0.0:2380
      - --initial-advertise-peer-urls=http://etcd2:2380
      - --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380
      - --initial-cluster-state=new
    volumes:
      - etcd2-data:/etcd-data
    networks:
      - nodex-net

  etcd3:
    image: quay.io/coreos/etcd:v3.5.17
    command:
      - etcd
      - --name=etcd3
      - --data-dir=/etcd-data
      - --listen-client-urls=http://0.0.0.0:2379
      - --advertise-client-urls=http://etcd3:2379
      - --listen-peer-urls=http://0.0.0.0:2380
      - --initial-advertise-peer-urls=http://etcd3:2380
      - --initial-cluster=etcd1=http://etcd1:2380,etcd2=http://etcd2:2380,etcd3=http://etcd3:2380
      - --initial-cluster-state=new
    volumes:
      - etcd3-data:/etcd-data
    networks:
      - nodex-net

  nodex-proxy:
    build:
      context: .
    # Or use a pre-built image:
    # image: nodex-proxy:latest
    ports:
      - "8663:8663"
      - "8664:8664"
    volumes:
      - ./config.yaml:/app/config.yaml:ro
    command: ["-config", "/app/config.yaml"]
    depends_on:
      - etcd1
      - etcd2
      - etcd3
    restart: unless-stopped
    networks:
      - nodex-net

volumes:
  etcd1-data:
  etcd2-data:
  etcd3-data:

networks:
  nodex-net:
    driver: bridge
```

The corresponding `config.yaml` should reference the etcd services by name:

```yaml
listen: "8663"
metric_listen: "8664"
etcd_endpoints:
  - "http://etcd1:2379"
  - "http://etcd2:2379"
  - "http://etcd3:2379"
log_level: "info"
proxy_config:
  default_rpc_timeout: 5000
  # ... (see config/config.example.yaml for full options)
```

Start:

```bash
docker compose up -d
```

Stop:

```bash
docker compose down
```

### 4. Kubernetes

#### ConfigMap

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: nodex-proxy-config
  namespace: default
data:
  config.yaml: |
    listen: "8663"
    metric_listen: "8664"
    admin_listen: "127.0.0.1:8665"
    etcd_endpoints:
      - "http://etcd-0.etcd-headless:2379"
      - "http://etcd-1.etcd-headless:2379"
      - "http://etcd-2.etcd-headless:2379"
    log_level: "info"
    proxy_config:
      default_rpc_timeout: 5000
      connection_pool_size: 2000
      processor:
        observability_log:
          enable: true
          enable_error_log: true
          slow_threshold:
            default: 500
        method_denied:
          - eth_newPendingTransactionFilter
          - txpool_content
          - txpool_inspect
          - txpool_contentFrom
          - txpool_status
```

#### Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: nodex-proxy
  namespace: default
  labels:
    app: nodex-proxy
spec:
  replicas: 3
  selector:
    matchLabels:
      app: nodex-proxy
  template:
    metadata:
      labels:
        app: nodex-proxy
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8664"
        prometheus.io/path: "/metrics"
    spec:
      containers:
        - name: nodex-proxy
          image: nodex-proxy:latest
          args: ["-config", "/etc/nodex-proxy/config.yaml"]
          ports:
            - name: rpc
              containerPort: 8663
              protocol: TCP
            - name: metrics
              containerPort: 8664
              protocol: TCP
          resources:
            requests:
              cpu: "500m"
              memory: "256Mi"
            limits:
              cpu: "2000m"
              memory: "1Gi"
          livenessProbe:
            httpGet:
              path: /metrics
              port: metrics
            initialDelaySeconds: 10
            periodSeconds: 15
          readinessProbe:
            httpGet:
              path: /status
              port: rpc
            initialDelaySeconds: 5
            periodSeconds: 10
          volumeMounts:
            - name: config
              mountPath: /etc/nodex-proxy
              readOnly: true
      volumes:
        - name: config
          configMap:
            name: nodex-proxy-config
```

#### Service

```yaml
apiVersion: v1
kind: Service
metadata:
  name: nodex-proxy
  namespace: default
  labels:
    app: nodex-proxy
spec:
  type: ClusterIP
  ports:
    - name: rpc
      port: 8663
      targetPort: rpc
      protocol: TCP
    - name: metrics
      port: 8664
      targetPort: metrics
      protocol: TCP
  selector:
    app: nodex-proxy
```

#### Management API access

The management API and pprof listen on `admin_listen` (default `127.0.0.1:8665`) inside the pod. Do not add this port to the container `ports` or to the Service. Reach it with `kubectl port-forward` to a pod (not `svc/`, since the port is not part of the Service):

```bash
kubectl -n default port-forward pod/<pod> 8665:8665
curl http://127.0.0.1:8665/getChains
```

Endpoints that persist to etcd (`addNode`, `setWeight`, `addMirror`, `writers/switchLeader`, ...) reach every instance through etcd. `addLocalNode`, `addLocalMirror`, and pprof only affect the pod you forwarded to.

Port-forwarding needs `get` on `pods` (kubectl reads the pod first) and `create` on `pods/portforward` (plus `get` on `pods/portforward` for WebSocket-based kubectl). Both can be granted temporarily and limited to a single pod with `resourceNames`.

#### HorizontalPodAutoscaler

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: nodex-proxy
  namespace: default
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: nodex-proxy
  minReplicas: 2
  maxReplicas: 10
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70
    - type: Resource
      resource:
        name: memory
        target:
          type: Utilization
          averageUtilization: 80
```

Apply all resources:

```bash
kubectl apply -f configmap.yaml
kubectl apply -f deployment.yaml
kubectl apply -f service.yaml
kubectl apply -f hpa.yaml
```

## Port Reference

| Port | Protocol | Description | Configuration Key |
|------|----------|-------------|-------------------|
| 8663 | TCP | JSON-RPC server (main) | `listen` or `-listen` flag |
| 8664 | TCP | Prometheus metrics (`/metrics`) | `metric_listen` |
| 8443 | TCP | JSON-RPC server over HTTPS; off unless configured | `tls.listen` |
| 8665 | TCP | Management API and pprof (`/debug/pprof/`); binds `127.0.0.1` by default, reach it with `kubectl port-forward` | `admin_listen` |

## Monitoring

### Prometheus

Metrics are exposed at `http://<host>:8664/metrics`. Add a scrape target to your Prometheus configuration:

```yaml
scrape_configs:
  - job_name: "nodex-proxy"
    scrape_interval: 15s
    static_configs:
      - targets: ["nodex-proxy:8664"]
```

For Kubernetes, the Deployment template includes Prometheus annotations for auto-discovery.

### Key Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `jrpcx_rpc_calls_started` | Counter | RPC calls initiated |
| `jrpcx_rpc_calls_finished` | Counter | RPC calls completed |
| `jrpcx_rpc_calls_failed` | Counter | Failed RPC calls |
| `jrpcx_rpc_calls_time` | Histogram | RPC latency in milliseconds |
| `jrpcx_rpc_request_payload_sizes` | Histogram | Request payload size |
| `jrpcx_rpc_response_payload_sizes` | Histogram | Response payload size |
| `jrpcx_rpc_batch_calls_finished` | Counter | Batch request count |
| `jrpcx_rpc_batch_calls_time` | Histogram | Batch request latency |
| `jrpcx_rpc_http_status_code` | Counter | HTTP status codes |
| `jrpcx_rpc_health_check_total` | Counter | Node health checks by `status`: `success`, `retry`, `timeout`, `create_failed` |
| `jrpcx_rpc_health_check_duration_ms` | Histogram | Time a node health check took, including retries (ms) |
| `jrpcx_rpc_archive_hash_cache_total` | Counter | Archive block-hash cache events: `hit`, `add` |
| `jrpcx_usage_flush_total` | Counter | Usage batches written to Kafka by `status`: `success`, `failed` |
| `jrpcx_usage_records_total` | Counter | Usage records by `status`: `sent`, `dropped` |
| `jrpcx_tls_cert_reload_errors_total` | Counter | Failed reloads of the HTTPS certificate (no labels) |

Common labels: `host`, `target`, `chain_id`, `chain_version`. Method metrics add `method`; `jrpcx_rpc_calls_started` also adds `sourcedapp`; failures add `status_code`, `upstream_related`, `reason`, and `node_addr`.

### Grafana

Import the Prometheus data source and create dashboards using the metrics above. Recommended panels:

- **RPC QPS**: `rate(jrpcx_rpc_calls_finished[5m])`
- **Error Rate**: `sum(rate(jrpcx_rpc_calls_failed[5m])) / (sum(rate(jrpcx_rpc_calls_finished[5m])) + sum(rate(jrpcx_rpc_calls_failed[5m])))`
- **P99 Latency**: `histogram_quantile(0.99, rate(jrpcx_rpc_calls_time_bucket[5m]))`

## etcd Service Discovery

nodex-proxy uses etcd to dynamically discover blockchain nodes and configuration. The proxy watches for `PUT` and `DELETE` events to add/remove nodes in real time.

### Key Structure

| Key Pattern | Description |
|-------------|-------------|
| `{chainId}/nodes/{nodeKey}` | State/Archive nodes |
| `{chainId}/nativeNodes/{nodeKey}` | Native fallback nodes |
| `{chainId}/lastBlockNumber` | Current chain block height |
| `{chainId}/gateway` | Gateway config (weights, method routes) |
| `{chainId}/mirror/{addrKey}` | Mirror targets |
| `{chainId}/version` | Chain version info |
| `{chainId}/{version}/nodes/{nodeKey}` | Versioned nodes |

### Register a Node

Use `etcdctl` to register a node:

```bash
# Register a state node for chain 1 (nodeType: 1 state, 2 archive)
etcdctl put "1/nodes/node1" '{"address":"geth-node1","port":8545,"nodeType":1,"stateType":1,"weight":100,"source":"manual"}'

# Register a native fallback node
etcdctl put "1/nativeNodes/native1" '{"address":"native-node1","port":8545,"stateType":1,"weight":100}'

# Set current block height (hex)
etcdctl put "1/lastBlockNumber" '{"latestBlockNumber":"0x1312d00"}'
```

### Node Health Check

When a new node is discovered via etcd:

1. An `eth_blockNumber` RPC call is sent to verify the node is reachable
2. On failure, retries every 5 seconds; the timeout of one check is configurable via `node_health_check_timeout`
3. Max wait time: 300 seconds (configurable via `node_health_check_max_wait`)
4. Only after a successful health check is the node added to the load balancer pool

## Production Tuning

### Connection Pool

```yaml
proxy_config:
  connection_pool_size: 2000    # Adjust based on expected concurrent connections
```

For high-traffic deployments, increase this value. Monitor connection-related errors and adjust accordingly.

### Timeouts

```yaml
proxy_config:
  default_rpc_timeout: 5000       # Default timeout for RPC calls (ms)
  node_health_check_timeout: 5    # Timeout of one health check (seconds)
  node_health_check_max_wait: 300 # Max wait for node to become healthy (seconds)
```

### Slow Request Thresholds

```yaml
proxy_config:
  processor:
    observability_log:
      enable: true
      enable_error_log: true
      slow_threshold:
        default: 500         # Default slow threshold (ms)
        rpc_methods:
          eth_call: 1000     # Per-method override
          eth_getLogs: 2000
```

### System Limits (Bare-Metal)

For high-traffic production deployments, increase system file descriptor limits:

```bash
# /etc/security/limits.conf
nodex    soft    nofile    65535
nodex    hard    nofile    65535
```
