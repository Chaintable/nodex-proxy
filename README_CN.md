# nodex-proxy

[English](README.md) | 中文

一个高性能的区块链 JSON-RPC 代理服务器，具备负载均衡、健康检查和可观测性等功能。它位于客户端与区块链节点之间，将请求分发到节点池中，同时提供高级流量管理能力。

## 功能特性

- **多链支持** — 同时管理多条区块链，支持按链独立配置
- **负载均衡** — 加权随机选择节点（支持网关权重与方法路由）
- **节点健康检查** — 自动健康验证，可配置超时和重试次数，通过检查后才加入节点池
- **请求镜像** — 将请求复制到镜像目标用于分析/监控
- **方法路由** — 基于包含/排除规则将特定 RPC 方法路由到特定节点子集
- **方法拒绝列表** — 拒绝配置中列出的 RPC 方法
- **可观测性** — Prometheus 指标、结构化慢请求/错误日志
- **服务发现** — 基于 etcd 的动态节点注册与配置
- **版本路由** — 支持版本化链端点，适用于多版本部署
- **批量请求支持** — 处理 JSON-RPC 批量请求，统一超时控制

## 架构

```
                    ┌──────────────────┐
                    │   HTTP 客户端    │
                    └────────┬─────────┘
                             │
                    ┌────────▼─────────┐
                    │  Hertz HTTP      │
                    │  服务器 (:8663)  │
                    └────────┬─────────┘
                             │
              ┌──────────────┼──────────────┐
              │              │              │
              ▼              ▼              ▼
        ┌──────────┐  ┌───────────┐  ┌───────────┐
        │  预处理  │  │  处理流水 │  │  后处理   │
        │ (校验)   │  │  线(处理) │  │  (日志)   │
        └────┬─────┘  └───────────┘  └───────────┘
             │
             ▼
        ┌───────────────────────────────────┐
        │           负载均衡器              │
        │  ┌─────────────────────────────┐  │
        │  │   节点选择策略              │  │
        │  │  (加权随机)                 │  │
        │  ├─────────────────────────────┤  │
        │  │  网关 (权重/路由)           │  │
        │  └─────────────────────────────┘  │
        └───────────────┬───────────────────┘
                        │
        ┌───────────────┼───────────────┐
        │               │               │
        ▼               ▼               ▼
   ┌─────────┐    ┌──────────┐   ┌──────────┐
   │  归档   │    │   状态   │   │   原生   │
   │  节点   │    │   节点   │   │   节点   │
   └─────────┘    └──────────┘   └──────────┘

   etcd ──── 服务发现 & 配置 ────►
   Prometheus ◄──── 指标 (:8664) ────
```

组件边界、请求生命周期、动态配置和运维设计细节请参考[设计架构](docs/architecture_cn.md)。

**节点选择逻辑：**

- `latest` / `pending` 区块 → 状态节点
- 距离最新区块 64 块以内 → 状态节点
- 落后最新区块超过 64 块 → 归档节点
- 上游返回 `-39008` → 在原生节点上重试

## 快速开始

> 完整的部署说明（Docker Compose、Kubernetes、systemd、生产调优）请参阅[部署指南](docs/deployment_cn.md)。

### 前置条件

- Go 1.26+
- etcd v3 集群（用于服务发现）

### 构建

```bash
go build -o node-proxy ./cmd/proxy
```

### Docker

```bash
docker build -t nodex-proxy:latest .
docker run -p 8663:8663 -p 8664:8664 -v $(pwd)/config.yaml:/app/config.yaml:ro nodex-proxy:latest -config /app/config.yaml
```

### 运行

```bash
./node-proxy -config config/config.example.yaml -listen 8663
```

**命令行参数：**

| 参数 | 说明 |
|------|------|
| `-config` | YAML 配置文件路径 |
| `-listen` | 覆盖 RPC 监听端口（优先级高于配置文件） |

**端口：**

| 端口 | 说明 |
|------|------|
| `8663` | RPC 服务（可通过 `-listen` 配置） |
| `8664` | Prometheus 指标端点 |
| `8443` | HTTPS 的 RPC 服务（`tls.listen`，默认关闭） |
| `127.0.0.1:8665` | 管理 API 和 pprof（`admin_listen`，默认只监听本地回环） |

管理 API（节点、权重、方法路由、writer、mirror 等接口）和 `/debug/pprof/` 没有认证，只在 `admin_listen` 上提供，不会出现在 RPC 端口。在 Kubernetes 中通过 `kubectl port-forward pod/<pod> 8665:8665` 访问。

设置 `tls.listen` 后，会在第二个端口上用 HTTPS（TLS 1.3）提供 `/status` 和 JSON-RPC；`listen` 仍然提供明文 HTTP。证书和私钥从 `tls.cert_file`、`tls.key_file` 读取，每 5 分钟重新读取一次，证书续期后不需要重启。重新读取失败时继续使用上一份证书，并累加 `jrpcx_tls_cert_reload_errors_total`。不要求客户端提供证书；到节点的连接仍是明文 HTTP。

## 配置

完整示例请参考 [config/config.example.yaml](config/config.example.yaml)。

### 核心配置

```yaml
listen: "8663"
metric_listen: "8664"
admin_listen: "127.0.0.1:8665"  # 管理 API + pprof，无认证，保持在本地回环
etcd_endpoints:
  - "http://127.0.0.1:2379"
log_level: "info"

# 可选的 HTTPS 端口，与 listen 并存；不配置则关闭。
tls:
  listen: "8443"
  cert_file: "/etc/tls/tls.crt"
  key_file: "/etc/tls/tls.key"

# 可选；空列表表示关闭用量上报。连接固定使用 AWS MSK IAM（TLS）。
usage:
  kafka_brokers:
    - "b-1.example.kafka.ap-northeast-1.amazonaws.com:9098"
  kafka_topic: "leafage-usage"
  report_interval: 5s
  # aws_region: "ap-northeast-1"  # 可选；已设置 AWS_REGION 或使用标准 MSK 域名时可省略

proxy_config:
  default_rpc_timeout: 5000            # 毫秒
  connection_pool_size: 2000
  etcd_prefix: ""
```

开启后，RPC 请求耗时会在本地按 `client-id` 聚合，`service` 固定为 `leafage`，
`resource_type` 固定为 `read`。达到 10,000 个聚合键或经过配置的
`report_interval`（默认 `5s`）时写入配置的 Kafka Topic。缺失或空白的 `client-id`
统一记为 `unknown`。`usage` 是聚合耗时的毫秒数，最小为 `1`。
`jrpcx_usage_aggregation_keys` 指标记录当前内存中的聚合键数量，包括正在写入 Kafka
的批次。发送采用 best-effort 语义：优雅退出时会发送最后一批内存数据，但进程崩溃或
Kafka 异常时允许丢失。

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

### 处理流水线

```yaml
proxy_config:
  processor:
    # 慢请求日志
    observability_log:
      enable: true
      enable_error_log: true
      slow_threshold:
        default: 500               # 毫秒
        rpc_methods:
          eth_call: 1000
          eth_getLogs: 2000

    # 请求镜像
    request_mirror:
      enable: false

    # 拒绝的 RPC 方法
    method_denied:
      - eth_newPendingTransactionFilter
      - txpool_content
      - txpool_inspect
      - txpool_contentFrom
      - txpool_status
```

## 服务发现（etcd）

节点和配置通过 etcd 管理，键结构如下：

| 键模式 | 说明 |
|--------|------|
| `{chainId}/nodes/{nodeKey}` | 状态/归档节点 |
| `{chainId}/nativeNodes/{nodeKey}` | 原生回退节点 |
| `{chainId}/lastBlockNumber` | 当前链区块高度 |
| `{chainId}/gateway` | 网关配置（权重、方法路由） |
| `{chainId}/mirror/{addrKey}` | 镜像目标 |
| `{chainId}/version` | 链版本信息 |
| `{chainId}/{version}/nodes/{nodeKey}` | 版本化节点 |

代理通过监听 etcd 的 `PUT` 和 `DELETE` 事件来动态添加/移除节点并在运行时更新配置。

## 健康检查

当通过 etcd 发现新节点时：

1. 发送区块高度 RPC 调用验证节点可达性：state/archive 节点用 `getLatestBlock`，native 节点用 `eth_blockNumber`
2. 单次检查受 `node_health_check_timeout` 限制（默认 **5 秒**）。失败后每 **5 秒** 重试一次，最多等待 `node_health_check_max_wait`（默认 **300 秒**）
3. 只有通过健康检查后，节点才会被加入负载均衡池

## 指标

Prometheus 指标暴露在 `http://<host>:8664/metrics`。

| 指标 | 类型 | 说明 |
|------|------|------|
| `jrpcx_rpc_calls_started` | Counter | 已发起的 RPC 调用数 |
| `jrpcx_rpc_calls_finished` | Counter | 已完成的 RPC 调用数 |
| `jrpcx_rpc_calls_failed` | Counter | 失败的 RPC 调用数 |
| `jrpcx_rpc_calls_time` | Histogram | RPC 延迟（毫秒） |
| `jrpcx_rpc_request_payload_sizes` | Histogram | 请求负载大小 |
| `jrpcx_rpc_response_payload_sizes` | Histogram | 响应负载大小 |
| `jrpcx_rpc_batch_calls_finished` | Counter | 批量请求数 |
| `jrpcx_rpc_batch_calls_time` | Histogram | 批量请求延迟 |
| `jrpcx_rpc_http_status_code` | Counter | HTTP 状态码 |
| `jrpcx_rpc_health_check_total` | Counter | 节点健康检查次数，按 `status` 区分：`success`、`retry`、`timeout`、`create_failed` |
| `jrpcx_rpc_health_check_duration_ms` | Histogram | 节点健康检查耗时，包含重试（毫秒） |
| `jrpcx_rpc_archive_hash_cache_total` | Counter | 归档区块哈希缓存事件：`hit`、`add` |
| `jrpcx_usage_flush_total` | Counter | 写入 Kafka 的用量批次数，按 `status` 区分：`success`、`failed` |
| `jrpcx_usage_records_total` | Counter | 用量记录数，按 `status` 区分：`sent`、`dropped` |

通用标签包括 `host`、`target`、`chain_id` 和 `chain_version`。按方法统计的指标会增加 `method`；`jrpcx_rpc_calls_started` 还会增加 `sourcedapp`；失败指标会增加 `status_code`、`upstream_related`、`reason` 和 `node_addr`。

## 主要依赖

| 依赖 | 用途 |
|------|------|
| [cloudwego/hertz](https://github.com/cloudwego/hertz) | HTTP 框架 |
| [ethereum/go-ethereum](https://github.com/ethereum/go-ethereum) | 以太坊类型 & RPC |
| [etcd/client/v3](https://github.com/etcd-io/etcd) | 服务发现 |
| [uber/zap](https://github.com/uber-go/zap) | 结构化日志 |
| [bytedance/sonic](https://github.com/bytedance/sonic) | 高性能 JSON |
| [prometheus/client_golang](https://github.com/prometheus/client_golang) | 指标采集 |

## 许可证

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
