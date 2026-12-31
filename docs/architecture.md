# Design Architecture

English | [中文](architecture_cn.md)

This document describes the runtime architecture of nodex-proxy as implemented in the current codebase. It focuses on component boundaries, request flow, dynamic configuration, and operational behavior.

## Goals

- Provide a single JSON-RPC entrypoint for many blockchain chains.
- Select healthy upstream nodes by chain, block context, node role, method route, and load-balancing strategy.
- Keep node membership, weights, method routing, mirrors, heights, and version overrides dynamic through etcd.
- Expose operational signals through Prometheus metrics and structured logs.
- Keep the process simple to deploy: a client-facing RPC listener, a loopback-only admin listener, and a metrics listener.

## Runtime Topology

```mermaid
flowchart LR
    Client["JSON-RPC clients"] -->|"POST /:chainId"| Hertz["Hertz server :8663"]
    Admin["Operators"] -->|"kubectl port-forward"| AdminSrv["admin server 127.0.0.1:8665"]

    Hertz --> Pre["Pre-processors"]
    Pre --> LB["LoadBalancer"]
    LB --> Selector["NodeSelector"]
    Selector --> State["State nodes"]
    Selector --> Archive["Archive nodes"]
    Selector --> Native["Native nodes"]
    LB --> Post["Post-processors"]

    Etcd["etcd"] --> Discover["Discovery watcher"]
    Discover -->|"node, height, gateway, mirror, version channels"| LB
    AdminSrv -->|"mutate etcd"| Etcd

    Pre --> Registry["Prometheus registry"]
    Post --> Registry
    Registry --> Metrics["metrics server :8664"]
```

The client-facing Hertz listener on `listen` serves only `/status` and JSON-RPC. Management endpoints and pprof are served by a second Hertz server on `admin_listen` (default `127.0.0.1:8665`), and Prometheus metrics by a separate HTTP server on `metric_listen`. When `tls.listen` is set, one more Hertz server serves the same `/status` and JSON-RPC routes over HTTPS.

## Main Components

| Component | Code | Responsibility |
|-----------|------|----------------|
| Process entrypoint | `cmd/proxy/main.go` | Load config, initialize etcd discovery, construct the load balancer, register management and JSON-RPC routes, start the RPC, admin, and metrics servers. |
| Config loader | `config/config.go`, `types/config.go` | Load top-level launch config and nested `proxy_config`, then fill proxy defaults. |
| etcd discovery | `discovery/etcd/discovery.go` | Load initial etcd state, watch dynamic updates, and publish typed events into channels. |
| Load balancer | `lb/lb.go` | Own request orchestration, preprocessing, node selection, upstream proxying, retry behavior, and postprocessing. |
| Node selector | `lb/selector/*` | Store per-chain node pools and choose a node by weighted random selection. |
| Gateway strategy | `lb/jsonrpc/gateway_map.go` | Maintain node weights and method routing rules for the random selector. |
| Request processors | `lb/jsonrpc/handler.go`, `lb/jsonrpc/hertz_process.go` | Validate methods, update metrics, rewrite special requests, mirror traffic, parse responses, and emit logs. |
| Management API | `http_handler/*` | Manage nodes, weights, method routes, writers, and mirror targets. Persistent changes are written to etcd where applicable. |

## Configuration Boundaries

The binary expects a top-level launch config:

```yaml
listen: "8663"
metric_listen: "8664"
admin_listen: "127.0.0.1:8665"
etcd_endpoints:
  - "http://127.0.0.1:2379"
log_level: "info"
proxy_config:
  default_rpc_timeout: 5000
  connection_pool_size: 2000
```

`listen`, `metric_listen`, and `admin_listen` belong to the process wrapper. Runtime proxy behavior belongs under `proxy_config`.

Important boundaries:

- `-listen` overrides only the RPC listen port. The server binds as `0.0.0.0:<listen>`.
- `metric_listen` controls the Prometheus endpoint port.
- `tls.listen` is the port of the optional HTTPS listener, bound as `0.0.0.0:<tls.listen>`; `listen` keeps serving plain HTTP. `tls.cert_file` and `tls.key_file` are read again every 5 minutes. TLS ends at this listener: clients are not asked for a certificate, and nodes are still reached over plain HTTP.
- `admin_listen` is the `host:port` of the management API and pprof. It defaults to `127.0.0.1:8665`; a non-loopback value logs a warning at startup because these endpoints have no authentication.
- `proxy_config` is loaded once at startup. Node, height, gateway, mirror, and version data are updated dynamically through etcd.
- Management endpoints and pprof are not served on the RPC listener. Reach the admin listener from inside the pod's network namespace, e.g. `kubectl port-forward pod/<pod> 8665:8665`.

## Request Lifecycle

1. A client sends a JSON-RPC request to `/:chainId`.
2. `LoadBalancer.ServeHTTP` parses the JSON-RPC body and builds a `RequestContext`.
3. The chain id is normalized. Hex numeric ids become decimal strings. If the request uses a base chain without an explicit version suffix, the chain version router may rewrite it to the active version from etcd.
4. Pre-processors run in order:

```text
method deny list
preprocessor metrics
getLatestBlock rewrite
request mirror
```

A single `getLatestBlock` request is rewritten to `getBlockByHeight` with the chain height from etcd. If the height is not known yet, the proxy answers `-32602`. `getLatestBlock` inside a batch is forwarded unchanged.

5. The selector chooses candidate nodes by request block context:

| Request context | Preferred node pool |
|-----------------|---------------------|
| `latest` or `pending` block, or no `Equals` block context | State nodes |
| Explicit block within 64 blocks of known head | State nodes |
| Explicit block more than 64 blocks behind known head, or `earliest` / `safe` / `finalized` | Archive nodes |
| Explicit block when the head is unknown | Archive nodes |
| Block hash (`Equals`) | State nodes, or archive nodes when the hash is in the archive hash cache |
| Contains-style block context | State nodes |
| Header `x-nodex-node-type: archive` | Archive nodes |
| Archive retry | Archive nodes |
| Native retry | Native nodes |

If a selected pool is empty, state and archive pools fall back to each other. Each pool prefers available nodes when any are available.

6. Method routes filter the candidate nodes for non-batch requests, then weights choose the final node. Missing weights default to `100`.
7. The selected node reverse-proxy handles the upstream request.
8. Retry rules may trigger a second upstream request:

| Error code | Retry target | Notes |
|------------|--------------|-------|
| `StateBlockNotFound` (`-39006`) | Archive node | Only when the first attempt was not already archive. |
| `CosmosPrecompile` (`-39008`) | Native node | Native retry changes the upstream path to `/`. |

When a non-batch request pinned to a block hash (`"type":"Equals"`) gets `-39006` from state and the archive retry serves it (HTTP 200, no `-39006`/`-39007`), the hash is remembered in a per-chain bounded cache ([otter](https://github.com/maypok86/otter), W-TinyLFU eviction; `archive_hash_cache_size`, default `1024`, negative disables). Later non-batch `Equals` requests with that hash on the same chain go straight to archive, skipping the state attempt. Hits and inserts are counted by `jrpcx_rpc_archive_hash_cache_total{chain_id,event}`.

9. Post-processors run in order:

```text
parse JSON-RPC response
log response
slow/error observability log
postprocessor metrics
```

## etcd Data Model

The discoverer reads and watches the configured prefix. The key suffixes below are interpreted as typed runtime data:

| Key suffix | Value type | Effect |
|------------|------------|--------|
| `{chainId}/nodes/{nodeKey}` | `TargetNode` JSON | Adds, updates, or removes state/archive nodes after health check. |
| `{chainId}/nativeNodes/{nodeKey}` | `TargetNode` JSON | Adds, updates, or removes native fallback nodes after health check. |
| `{chainId}/lastBlockNumber` | `ChainHeight` JSON | Updates known chain head height for state/archive selection. |
| `{chainId}/gateway` | `Gateway` JSON | Updates node weights and method routes. |
| `{chainId}/mirror/{addrKey}` | `MirrorTarget` JSON | Adds or removes mirror targets and optional mirror rate limits. |
| `{chainId}/version` | JSON string or `{ "version": "..." }` | Overrides base-chain routing to a versioned chain id. |
| `{chainId}/{version}/nodes/{nodeKey}` | `TargetNode` JSON | Registers nodes for a versioned chain. The chain id is normalized to `{chainId}-{version}` internally. |

Node values contain:

```json
{
  "address": "127.0.0.1",
  "port": 8545,
  "nodeType": 1,
  "stateType": 1,
  "weight": 100,
  "source": "manual"
}
```

`nodeType` is `1` for state nodes and `2` for archive nodes. Native nodes are stored under `nativeNodes` and marked with source `native` by the discoverer.

## Control Plane

Management endpoints are registered on the admin server (`admin_listen`), not on the JSON-RPC listener. The endpoints are:

| Endpoint | Purpose |
|----------|---------|
| `GET /getChains`, `GET /:chainId/getAllNodes`, `GET /:chainId/debug_chooseOneNode` | Inspect known chains, nodes, and selection behavior. |
| `POST /:chainId/addNode`, `PUT /:chainId/updateNode/:nodeKey`, `DELETE /:chainId/deleteNode/:nodeKey` | Persist node changes to etcd. Update and delete accept only nodes whose `source` is `manual`. |
| `POST /:chainId/addLocalNode`, `DELETE /:chainId/deleteLocalNode/:nodeKey` | Change in-memory node state without persisting to etcd. |
| `POST /:chainId/setWeight`, `GET /:chainId/getWeight`, `DELETE /:chainId/deleteWeight` | Manage gateway weights. |
| `POST /:chainId/addMethodRoute`, `POST /:chainId/removeMethodRoute`, `DELETE /:chainId/deleteMethodRoute/:method` | Manage method-specific include/exclude routing. |
| `GET /:chainId/getAllMethodRoutes`, `GET /:chainId/getMethodRoute/:method` | Read method routes from etcd. |
| `POST /:chainId/addMirror`, `DELETE /:chainId/deleteMirror`, `DELETE /:chainId/deleteAllMirrors` | Persist mirror targets through etcd. |
| `POST /:chainId/addLocalMirror`, `DELETE /:chainId/deleteLocalMirror`, `DELETE /:chainId/deleteAllLocalMirrors` | Change in-memory mirror targets only. |
| `GET /:chainId/getMirrors`, `GET /getAllMirrors` | Read in-memory mirror targets. |
| `GET /:chainId/writers`, `GET /:chainId/writers/leader`, `POST /:chainId/writers/switchLeader` | List writers, read the assigned leader, and switch it. |
| `/debug/pprof/*` | Go runtime profiles. |

These endpoints mutate routing state and have no authentication, so `admin_listen` binds loopback by default. Endpoints that persist to etcd reach every instance, so port-forwarding to any pod is enough; the `Local` endpoints and pprof only affect the pod you are connected to.

## Observability

Metrics are exposed at `http://<host>:<metric_listen>/metrics`.

Common metric labels are `host`, `target`, `chain_id`, and `chain_version`. Method metrics add `method`; `jrpcx_rpc_calls_started` adds `sourcedapp`; failed call metrics add `status_code`, `upstream_related`, `reason`, and `node_addr`.

Request logs use the request context, including source headers such as `x-dbk-biz`, `x-dbk-source-host`, `x-dbk-source`, `x-dbk-env`, and `x-dbk-server-version`.

Slow/error observability logs are controlled by:

```yaml
proxy_config:
  processor:
    observability_log:
      enable: true
      enable_error_log: true
      slow_threshold:
        default: 500
        rpc_methods:
          eth_call: 1000
```

## Failure Handling

- A newly discovered node is not added to the pool until health check succeeds.
- Health checks retry on a configured interval until `node_health_check_max_wait`.
- No available node returns HTTP `200` with JSON-RPC error code `-32603`.
- Upstream HTTP `502` and `504` responses are converted into JSON-RPC error responses and counted by metrics.
- When the upstream request itself fails, a read timeout (no complete response within the RPC timeout) answers `504` with error code `-41002`; failing to reach the node (dial error, closed connection, exhausted connection pool) answers `502` with `-32603`. Neither case is retried.
- Request mirroring is asynchronous and does not affect the primary response.
- Batch requests are parsed and proxied, but method route filtering is skipped for random selection and batch responses are not parsed as single JSON-RPC response objects.

## Deployment Shape

A typical deployment contains:

```text
clients
  -> load balancer or ingress
    -> nodex-proxy :8663
      -> upstream state/archive/native blockchain nodes

operators
  -> kubectl port-forward pod/<pod> 8665:8665
    -> nodex-proxy admin listener 127.0.0.1:8665 (management API, pprof)
      -> etcd

prometheus
  -> nodex-proxy :8664/metrics
```

Run multiple nodex-proxy instances against the same etcd cluster for horizontal scale. Each instance maintains local in-memory selector state from etcd watches, so etcd is the shared control-plane source of truth.
