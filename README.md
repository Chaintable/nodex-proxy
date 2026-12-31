# nodex-proxy

English | [中文](README_CN.md)

A high-performance blockchain JSON-RPC proxy server with load balancing, health checking, and observability. It sits between clients and blockchain nodes, distributing requests across a pool of nodes while providing advanced traffic management capabilities.

## Features

- **Multi-Chain Support** — Manage multiple blockchain chains simultaneously with per-chain configuration
- **Load Balancing** — Weighted random node selection (gateway weights and method routes)
- **Node Health Checking** — Automatic health verification with configurable timeouts and retries before adding nodes to the pool
- **Request Mirroring** — Duplicate requests to mirror targets for analysis/monitoring
- **Method Routing** — Route specific RPC methods to specific node subsets based on inclusion/exclusion rules
- **Method Deny List** — Reject configured RPC methods
- **Observability** — Prometheus metrics, structured slow/error request logging
- **Service Discovery** — etcd-based dynamic node registration and configuration
- **Version Routing** — Support for versioned chain endpoints for multi-version deployments
- **Batch Request Support** — Handle JSON-RPC batch requests with unified timeout

## Architecture

```
                    ┌──────────────────┐
                    │   HTTP Clients   │
                    └────────┬─────────┘
                             │
                    ┌────────▼─────────┐
                    │  Hertz HTTP      │
                    │  Server (:8663)  │
                    └────────┬─────────┘
                             │
              ┌──────────────┼──────────────┐
              │              │              │
              ▼              ▼              ▼
        ┌──────────┐  ┌───────────┐  ┌───────────┐
        │  Pre-    │  │ Processor │  │  Post-    │
        │Processor │  │ Pipeline  │  │Processor  │
        │(Validate)│  │ (Handle)  │  │ (Log)     │
        └────┬─────┘  └───────────┘  └───────────┘
             │
             ▼
        ┌───────────────────────────────────┐
        │         Load Balancer             │
        │  ┌─────────────────────────────┐  │
        │  │  Node Selector Strategy     │  │
        │  │  (Weighted Random)          │  │
        │  ├─────────────────────────────┤  │
        │  │  Gateway (Weights/Routes)   │  │
        │  └─────────────────────────────┘  │
        └───────────────┬───────────────────┘
                        │
        ┌───────────────┼───────────────┐
        │               │               │
        ▼               ▼               ▼
   ┌─────────┐    ┌──────────┐   ┌──────────┐
   │ Archive │    │  State   │   │  Native  │
   │  Nodes  │    │  Nodes   │   │  Nodes   │
   └─────────┘    └──────────┘   └──────────┘

   etcd ──── Service Discovery & Config ────►
   Prometheus ◄──── Metrics (:8664) ────
```

For component boundaries, request lifecycle, dynamic configuration, and operational design details, see the [Design Architecture](docs/architecture.md).

**Node selection logic:**

- `latest` / `pending` block → State nodes
- Within 64 blocks of head → State nodes
- More than 64 blocks behind → Archive nodes
- Upstream returns `-39008` → retried on Native nodes

## Quick Start

> For comprehensive deployment instructions (Docker Compose, Kubernetes, systemd, production tuning), see the [Deployment Guide](docs/deployment.md).

### Prerequisites

- Go 1.26+
- etcd v3 cluster (for service discovery)

### Build

```bash
go build -o node-proxy ./cmd/proxy
```

### Docker

```bash
docker build -t nodex-proxy:latest .
docker run -p 8663:8663 -p 8664:8664 -v $(pwd)/config.yaml:/app/config.yaml:ro nodex-proxy:latest -config /app/config.yaml
```

### Run

```bash
./node-proxy -config config/config.example.yaml -listen 8663
```

**Flags:**

| Flag | Description |
|------|-------------|
| `-config` | Path to YAML configuration file |
| `-listen` | Override RPC listen port (takes precedence over config) |

**Ports:**

| Port | Description |
|------|-------------|
| `8663` | RPC server (configurable via `-listen`) |
| `8664` | Prometheus metrics endpoint |
| `8443` | RPC server over HTTPS (`tls.listen`, off by default) |
| `127.0.0.1:8665` | Management API and pprof (`admin_listen`, loopback only by default) |

The management API (node, weight, method route, writer, and mirror endpoints) and `/debug/pprof/` have no authentication and are served only on `admin_listen`, never on the RPC port. In Kubernetes, reach them with `kubectl port-forward pod/<pod> 8665:8665`.

Set `tls.listen` to also serve `/status` and JSON-RPC over HTTPS (TLS 1.3) on a second port; `listen` keeps serving plain HTTP. The certificate and key are read from `tls.cert_file` and `tls.key_file`, and read again every 5 minutes, so a renewed certificate is served without a restart. A reload that fails keeps the previous certificate and increments `jrpcx_tls_cert_reload_errors_total`. Clients are not asked for a certificate, and connections to nodes stay plain HTTP.

## Configuration

See [config/config.example.yaml](config/config.example.yaml) for a full example.

### Core Settings

```yaml
listen: "8663"
metric_listen: "8664"
admin_listen: "127.0.0.1:8665"  # management API + pprof, no auth: keep on loopback
etcd_endpoints:
  - "http://127.0.0.1:2379"
log_level: "info"

# Optional HTTPS listener next to listen; omit to disable.
tls:
  listen: "8443"
  cert_file: "/etc/tls/tls.crt"
  key_file: "/etc/tls/tls.key"

# Optional; an empty list disables usage reporting. Connections use AWS MSK IAM over TLS.
usage:
  kafka_brokers:
    - "b-1.example.kafka.ap-northeast-1.amazonaws.com:9098"
  kafka_topic: "leafage-usage"
  report_interval: 5s
  # aws_region: "ap-northeast-1"  # optional if AWS_REGION is set or broker hostnames are MSK endpoints

proxy_config:
  default_rpc_timeout: 5000            # milliseconds
  connection_pool_size: 2000
  etcd_prefix: ""
```

When enabled, RPC duration is aggregated in memory by `client-id` for service
`leafage` and resource type `read`, then written to the configured Kafka topic.
A batch is flushed as soon as it reaches 10,000 aggregation keys or the
configured `report_interval` elapses (default `5s`). A missing or blank
`client-id` is reported as `unknown`. `usage` is the aggregated duration in
milliseconds and is reported as at least `1`.
`jrpcx_usage_aggregation_keys` reports the current number of aggregation keys
held in memory, including batches being written. Delivery is best-effort: the
final in-memory batch is sent during graceful shutdown, but data can be lost on
process crashes or Kafka failures.

```json
{
  "id": "3c9d1b7e-52aa-4f0e-8d21-77b4e0c9a1f2",
  "client_id": "instance:019f45e26c307c86bd45ab350bb52ca8",
  "service": "leafage",
  "resource_type": "read",
  "usage": 123,
  "timestamp": 1783568373000
}
```

### Processor Pipeline

```yaml
proxy_config:
  processor:
    # Slow request logging
    observability_log:
      enable: true
      enable_error_log: true
      slow_threshold:
        default: 500               # ms
        rpc_methods:
          eth_call: 1000
          eth_getLogs: 2000

    # Request mirroring
    request_mirror:
      enable: false

    # Denied RPC methods
    method_denied:
      - eth_newPendingTransactionFilter
      - txpool_content
      - txpool_inspect
      - txpool_contentFrom
      - txpool_status
```

## Service Discovery (etcd)

Nodes and configuration are managed through etcd with the following key structure:

| Key Pattern | Description |
|-------------|-------------|
| `{chainId}/nodes/{nodeKey}` | State/Archive nodes |
| `{chainId}/nativeNodes/{nodeKey}` | Native fallback nodes |
| `{chainId}/lastBlockNumber` | Current chain block height |
| `{chainId}/gateway` | Gateway config (weights, method routes) |
| `{chainId}/mirror/{addrKey}` | Mirror targets |
| `{chainId}/version` | Chain version info |
| `{chainId}/{version}/nodes/{nodeKey}` | Versioned nodes |

The proxy watches for etcd `PUT` and `DELETE` events to dynamically add/remove nodes and update configurations at runtime.

## Health Checking

When a new node is discovered via etcd:

1. A block-height RPC call is sent to verify the node is reachable: `getLatestBlock` for state/archive nodes, `eth_blockNumber` for native nodes
2. Each attempt is bounded by `node_health_check_timeout` (default: **5s**). On failure, retries every **5 seconds** up to `node_health_check_max_wait` (default: **300s**)
3. Only after a successful health check is the node added to the load balancer pool

## Metrics

Prometheus metrics are exposed at `http://<host>:8664/metrics`.

| Metric | Type | Description |
|--------|------|-------------|
| `jrpcx_rpc_calls_started` | Counter | RPC calls initiated |
| `jrpcx_rpc_calls_finished` | Counter | RPC calls completed |
| `jrpcx_rpc_calls_failed` | Counter | Failed RPC calls |
| `jrpcx_rpc_calls_time` | Histogram | RPC latency (ms) |
| `jrpcx_rpc_request_payload_sizes` | Histogram | Request payload size |
| `jrpcx_rpc_response_payload_sizes` | Histogram | Response payload size |
| `jrpcx_rpc_batch_calls_finished` | Counter | Batch request count |
| `jrpcx_rpc_batch_calls_time` | Histogram | Batch request latency |
| `jrpcx_rpc_http_status_code` | Counter | HTTP status codes |
| `jrpcx_tls_cert_reload_errors_total` | Counter | Failed reloads of the HTTPS certificate (no labels) |
| `jrpcx_rpc_health_check_total` | Counter | Node health checks by `status`: `success`, `retry`, `timeout`, `create_failed` |
| `jrpcx_rpc_health_check_duration_ms` | Histogram | Time a node health check took, including retries (ms) |
| `jrpcx_rpc_archive_hash_cache_total` | Counter | Archive block-hash cache events: `hit`, `add` |
| `jrpcx_usage_flush_total` | Counter | Usage batches written to Kafka by `status`: `success`, `failed` |
| `jrpcx_usage_records_total` | Counter | Usage records by `status`: `sent`, `dropped` |

Common labels include `host`, `target`, `chain_id`, and `chain_version`. Method metrics add `method`; `jrpcx_rpc_calls_started` also adds `sourcedapp`; failures add `status_code`, `upstream_related`, `reason`, and `node_addr`.

## Key Dependencies

| Dependency | Purpose |
|------------|---------|
| [cloudwego/hertz](https://github.com/cloudwego/hertz) | HTTP framework |
| [ethereum/go-ethereum](https://github.com/ethereum/go-ethereum) | Ethereum types & RPC |
| [etcd/client/v3](https://github.com/etcd-io/etcd) | Service discovery |
| [uber/zap](https://github.com/uber-go/zap) | Structured logging |
| [bytedance/sonic](https://github.com/bytedance/sonic) | High-performance JSON |
| [prometheus/client_golang](https://github.com/prometheus/client_golang) | Metrics |

## License

MIT License

Copyright (c) 2022 DeBank Inc. <admin@debank.com>

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
