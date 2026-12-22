package lb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/Chaintable/nodex-proxy/discovery"
	"github.com/Chaintable/nodex-proxy/lb/jsonrpc/metrics"
	"github.com/Chaintable/nodex-proxy/lb/lbnode"
	"github.com/Chaintable/nodex-proxy/lib/log"
	"go.opentelemetry.io/otel/attribute"
)

const (
	maxConcurrentHealthChecks = 64
	maxHealthCheckRespBytes   = 16 << 20
)

// NodeHealthChecker is responsible for checking node health before adding to the pool
type NodeHealthChecker struct {
	healthCheckTimeout time.Duration
	maxWaitTime        time.Duration
	retryInterval      time.Duration
	httpClient         *http.Client
	probeSem           chan struct{}
}

// NewNodeHealthChecker creates a new health checker
func NewNodeHealthChecker(healthCheckTimeout, maxWaitTime time.Duration) *NodeHealthChecker {
	return &NodeHealthChecker{
		healthCheckTimeout: healthCheckTimeout,
		maxWaitTime:        maxWaitTime,
		retryInterval:      5 * time.Second,
		httpClient: &http.Client{
			Timeout: healthCheckTimeout,
		},
		probeSem: make(chan struct{}, maxConcurrentHealthChecks),
	}
}

// CheckNodeHealth performs a health check on a node by querying block height
func (hc *NodeHealthChecker) CheckNodeHealth(ctx context.Context, tempNode *discovery.TargetNode) (*lbnode.Node, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	startTime := time.Now()

	targetNode, err := lbnode.New(
		tempNode.NodeKey,
		tempNode.Address,
		tempNode.Port,
		tempNode.Weight,
		tempNode.NodeType,
		lbnode.WithSource(tempNode.Source),
	)
	if err != nil {
		log.Error("failed to create node for health check",
			err,
			log.Any("node_key", tempNode.NodeKey),
			log.Any("address", tempNode.Address))
		hc.recordHealthCheckMetric(tempNode.ChainId, tempNode.NodeKey, "create_failed", time.Since(startTime))
		return nil, err
	}

	// Set initial state
	targetNode.SetState(tempNode.StateType)

	// Perform health check with retry logic. Queue wait time on probeSem is
	// excluded from upstreamElapsed so discovery bursts do not starve healthy
	// nodes out of their maxWaitTime budget.
	retryInterval := hc.retryInterval
	if retryInterval <= 0 {
		retryInterval = 5 * time.Second
	}
	attemptCount := 0
	var upstreamElapsed time.Duration

	returnTimeout := func(attempts int, elapsed time.Duration) (*lbnode.Node, error) {
		duration := time.Since(startTime)
		log.Error("node health check failed after max wait time",
			fmt.Errorf("health check failed after %d attempts", attempts),
			log.Any("node_key", tempNode.NodeKey),
			log.Any("address", targetNode.Addr()),
			log.Any("chain_id", tempNode.ChainId),
			log.Any("duration_sec", duration.Seconds()),
			log.Any("attempts", attempts),
			log.Any("max_wait_time_sec", hc.maxWaitTime.Seconds()))
		hc.recordHealthCheckMetric(tempNode.ChainId, tempNode.NodeKey, "timeout", duration)
		return nil, fmt.Errorf("health check failed after %d attempts and %v", attempts, elapsed)
	}

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if hc.maxWaitTime > 0 && upstreamElapsed >= hc.maxWaitTime {
			return returnTimeout(attemptCount, upstreamElapsed)
		}

		if hc.probeSem != nil {
			select {
			case hc.probeSem <- struct{}{}:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		attemptTimeout := hc.healthCheckTimeout
		if attemptTimeout <= 0 {
			attemptTimeout = 5 * time.Second
		}
		if hc.maxWaitTime > 0 {
			rem := hc.maxWaitTime - upstreamElapsed
			if rem <= 0 {
				if hc.probeSem != nil {
					<-hc.probeSem
				}
				return returnTimeout(attemptCount, upstreamElapsed)
			}
			if rem < attemptTimeout {
				attemptTimeout = rem
			}
		}

		attemptCount++
		if attemptCount > 1 {
			log.Warn("health check failed, retrying",
				log.Any("node_key", tempNode.NodeKey),
				log.Any("address", targetNode.Addr()),
				log.Any("chain_id", tempNode.ChainId),
				log.Any("attempt", attemptCount-1),
				log.Any("elapsed_sec", upstreamElapsed.Seconds()),
				log.Any("max_wait_time_sec", hc.maxWaitTime.Seconds()))
			metrics.IncrNodeHealthCheckTotal(tempNode.ChainId, tempNode.NodeKey, "retry")
		}
		probeCtx, cancelProbe := context.WithTimeout(ctx, attemptTimeout)
		attemptStart := time.Now()
		success := hc.runHealthProbe(probeCtx, targetNode)
		cancelProbe()
		if hc.probeSem != nil {
			<-hc.probeSem
		}
		upstreamElapsed += time.Since(attemptStart)

		if err := ctx.Err(); err != nil {
			return nil, err
		}

		if success {
			duration := time.Since(startTime)
			log.Info("node health check passed",
				log.Any("node_key", tempNode.NodeKey),
				log.Any("address", targetNode.Addr()),
				log.Any("chain_id", tempNode.ChainId),
				log.Any("duration_sec", duration.Seconds()),
				log.Any("attempts", attemptCount))
			hc.recordHealthCheckMetric(tempNode.ChainId, tempNode.NodeKey, "success", duration)
			return targetNode, nil
		}

		// Check if we've exceeded maxWaitTime
		if hc.maxWaitTime <= 0 || upstreamElapsed >= hc.maxWaitTime {
			return returnTimeout(attemptCount, upstreamElapsed)
		}

		// Compute remaining budget before sleeping; only log/count a retry when
		// another probe attempt will actually execute after the backoff timer.
		sleepDur := retryInterval
		timedOut := false
		if hc.maxWaitTime > 0 {
			if rem := hc.maxWaitTime - upstreamElapsed; rem <= sleepDur {
				sleepDur = rem
				timedOut = true
			}
		}
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		upstreamElapsed += sleepDur
		if timedOut {
			return returnTimeout(attemptCount, upstreamElapsed)
		}
	}
}

// processHealthCheck performs the actual health check by querying block height.
func (hc *NodeHealthChecker) processHealthCheck(node *lbnode.Node) bool {
	return hc.processHealthCheckWithContext(context.Background(), node)
}

func (hc *NodeHealthChecker) processHealthCheckWithContext(ctx context.Context, node *lbnode.Node) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	if hc.probeSem != nil {
		select {
		case hc.probeSem <- struct{}{}:
			defer func() { <-hc.probeSem }()
		case <-ctx.Done():
			return false
		}
	}
	return hc.runHealthProbe(ctx, node)
}

func (hc *NodeHealthChecker) runHealthProbe(ctx context.Context, node *lbnode.Node) bool {
	if ctx == nil {
		ctx = context.Background()
	}

	// Construct JSON-RPC request for getting block height.
	// native nodes should use standard EVM JSON-RPC method eth_blockNumber.
	method := "getLatestBlock"
	if node.Source() == "native" {
		method = "eth_blockNumber"
	}
	reqBody := map[string]interface{}{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  []interface{}{},
		"id":      1,
	}

	reqBytes, err := json.Marshal(reqBody)
	if err != nil {
		log.Error("failed to marshal health check request", err)
		return false
	}

	// Make HTTP request
	url := fmt.Sprintf("http://%s", node.Addr())
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(reqBytes))
	if err != nil {
		log.Error("failed to create health check request",
			err,
			log.Any("url", url))
		return false
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := hc.httpClient.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			log.Error("health check request failed",
				err,
				log.Any("url", url),
				log.Any("node_key", node.Key()))
		}
		return false
	}
	defer resp.Body.Close()

	// Check response status
	if resp.StatusCode != http.StatusOK {
		log.Warn("health check returned non-200 status",
			log.Any("status_code", resp.StatusCode),
			log.Any("url", url),
			log.Any("node_key", node.Key()))
		return false
	}

	// Read response body with an upper bound so a misbehaving endpoint
	// cannot exhaust process memory.
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxHealthCheckRespBytes+1))
	if err != nil {
		if ctx.Err() == nil {
			log.Error("failed to read health check response",
				err,
				log.Any("url", url))
		}
		return false
	}
	if len(body) > maxHealthCheckRespBytes {
		log.Warn("health check response exceeded size limit",
			log.Any("url", url),
			log.Any("node_key", node.Key()),
			log.Any("limit_bytes", maxHealthCheckRespBytes))
		return false
	}

	// Parse response
	var rpcResp struct {
		Jsonrpc string          `json:"jsonrpc"`
		Result  json.RawMessage `json:"result,omitempty"`
		Error   *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error,omitempty"`
		ID interface{} `json:"id"`
	}

	if err := json.Unmarshal(body, &rpcResp); err != nil {
		log.Error("failed to unmarshal health check response",
			err,
			log.Any("url", url),
			log.Any("body", string(body)))
		return false
	}

	// Check for RPC error
	if rpcResp.Error != nil {
		log.Warn("health check RPC returned error",
			log.Any("error_code", rpcResp.Error.Code),
			log.Any("error_message", rpcResp.Error.Message),
			log.Any("url", url),
			log.Any("node_key", node.Key()))
		return false
	}

	// Check if result exists
	if len(rpcResp.Result) == 0 {
		log.Warn("health check returned empty result",
			log.Any("url", url),
			log.Any("node_key", node.Key()))
		return false
	}

	log.Debug("health check succeeded",
		log.Any("url", url),
		log.Any("node_key", node.Key()),
		log.Any("result", string(rpcResp.Result)))

	return true
}

// recordHealthCheckMetric records health check metrics
func (hc *NodeHealthChecker) recordHealthCheckMetric(chainId, nodeKey, status string, duration time.Duration) {
	// Use metrics package to record metrics
	metrics.IncrNodeHealthCheckTotal(chainId, nodeKey, status)
	metrics.ObserveNodeHealthCheckDuration(chainId, nodeKey, status, duration)

	// Use observability to record metric
	attributes := []attribute.KeyValue{
		attribute.String("chain_id", chainId),
		attribute.String("node_key", nodeKey),
		attribute.String("status", status),
		attribute.Float64("duration_sec", duration.Seconds()),
	}

	log.Observe("node_health_check", attributes...)
}
