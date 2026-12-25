package jsonrpc

import (
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Chaintable/nodex-proxy/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMetricChainLabels(t *testing.T) {
	cases := []struct {
		name          string
		ctx           *types.RequestContext
		expectChainID string
		expectVersion string
	}{
		{
			name: "base chain without version",
			ctx: &types.RequestContext{
				BaseChainId: "1",
				ChainId:     "1",
			},
			expectChainID: "1",
			expectVersion: "",
		},
		{
			name: "override version from chain id",
			ctx: &types.RequestContext{
				BaseChainId: "1",
				ChainId:     "1-v1",
			},
			expectChainID: "1",
			expectVersion: "v1",
		},
		{
			name: "explicit chain uuid",
			ctx: &types.RequestContext{
				BaseChainId: "1",
				ChainUUID:   "beta",
				ChainId:     "1-beta",
			},
			expectChainID: "1",
			expectVersion: "beta",
		},
		{
			name: "fallback to chain id when base empty",
			ctx: &types.RequestContext{
				ChainId: "56",
			},
			expectChainID: "56",
			expectVersion: "",
		},
		{
			name: "non-prefixed version not extracted",
			ctx: &types.RequestContext{
				BaseChainId: "1",
				ChainId:     "1v1",
			},
			expectChainID: "1",
			expectVersion: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chainID, chainVersion := metricChainLabels(tc.ctx)
			assert.Equal(t, tc.expectChainID, chainID)
			assert.Equal(t, tc.expectVersion, chainVersion)
		})
	}
}

func TestFailureNodeAddr(t *testing.T) {
	cases := []struct {
		name string
		ctx  *types.RequestContext
		want string
	}{
		{name: "nil context", ctx: nil, want: "unknown"},
		{name: "empty node addr", ctx: &types.RequestContext{}, want: "unknown"},
		{name: "blank node addr", ctx: &types.RequestContext{TargetNodeAddr: " "}, want: "unknown"},
		{name: "node addr", ctx: &types.RequestContext{TargetNodeAddr: "10.0.0.12:8545"}, want: "10.0.0.12:8545"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, failureNodeAddr(tc.ctx))
		})
	}
}

func TestShouldRecordResponsePayloadSize(t *testing.T) {
	cases := []struct {
		name             string
		statusCode       int
		ctx              *types.RequestContext
		responseBodySize int
		want             bool
	}{
		{
			name:             "success response with body",
			statusCode:       http.StatusOK,
			ctx:              &types.RequestContext{},
			responseBodySize: 42,
			want:             true,
		},
		{
			name:             "empty body",
			statusCode:       http.StatusOK,
			ctx:              &types.RequestContext{},
			responseBodySize: 0,
			want:             false,
		},
		{
			name:             "request context error",
			statusCode:       http.StatusOK,
			ctx:              &types.RequestContext{Error: errors.New("upstream error")},
			responseBodySize: 42,
			want:             false,
		},
		{
			name:             "non 2xx response",
			statusCode:       http.StatusBadGateway,
			ctx:              &types.RequestContext{},
			responseBodySize: 42,
			want:             false,
		},
		{
			name:             "nil request context",
			statusCode:       http.StatusOK,
			ctx:              nil,
			responseBodySize: 42,
			want:             false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, shouldRecordResponsePayloadSize(tc.statusCode, tc.ctx, tc.responseBodySize))
		})
	}
}

func TestGetLatestBlockRewriteKeepsRequestID(t *testing.T) {
	log.InitLogger("error")
	heightMap := NewHeightMap()
	height := hexutil.Big(*big.NewInt(42))
	heightMap.SetHeight("1", &height)

	c := app.NewContext(0)
	c.Request.SetBody([]byte(`{"jsonrpc":"2.0","method":"getLatestBlock","params":[],"id":"req-9"}`))
	_, reqs, _, err := jsonrpc.ParseRequest(&c.Request)
	require.NoError(t, err)
	processData := &types.RequestContext{ChainId: "1", Method: jsonrpc.GetLatestBlock, RequestBody: reqs}

	getLatestBlockHertz(heightMap)(c, processData)

	require.Contains(t, string(c.Request.Body()), `"method":"getBlockByHeight"`)
	require.Contains(t, string(c.Request.Body()), `"id":"req-9"`)
	// The parsed request was made independent of the rewritten body.
	require.Equal(t, `"req-9"`, string(processData.RequestBody[0].ID))
	require.Equal(t, jsonrpc.GetLatestBlock, processData.RequestBody[0].Method)
}

func gatherMetricByLabels(t *testing.T, metricName string, want map[string]string) *dto.Metric {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != metricName {
			continue
		}
		for _, m := range family.GetMetric() {
			matched := true
			for wantName, wantVal := range want {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == wantName && lp.GetValue() == wantVal {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if matched {
				return m
			}
		}
	}
	return nil
}

func TestMetricProcessorsNormalizeWithoutMutatingRequestContext(t *testing.T) {
	log.InitLogger("error")
	limiter := newMetricLabelLimiter(metricLabelLimits{
		chains:            1,
		chainVersions:     1,
		hosts:             2,
		targets:           1,
		dynamicMethods:    1,
		sourceDapps:       1,
		dynamicErrorCodes: 0,
		nodeAddrs:         0,
	})

	pre := updatePreprocessorMetricsHertzWithLimiter(limiter)
	post := updatePostProcessorMetricsHertzWithLimiter(limiter)

	// Use a unique host admitted into the limiter so we can inspect exact series.
	uniqueHost := types.ProcessorHost(fmt.Sprintf("norm-test-%d.example.local", time.Now().UnixNano()))

	// 1. UnknownChain request with invalid method, dapp, error code, node addr, and HTTP status.
	rawErr := &jsonrpc.ErrorObject{Code: 777777, Message: "custom error"}
	rawMethod := jsonrpc.RPCMethod("bad method/\xff")
	rawNodeAddr := "node-1.example.local:8545"
	rawDapp := strings.Repeat("x", maxMetricSourceDappBytes+10)

	c := app.NewContext(0)
	c.Request.Header.Set(headerDappKey, rawDapp)
	c.Response.SetStatusCode(999)
	c.Response.SetBodyString(`{"jsonrpc":"2.0","id":1,"error":{"code":777777,"message":"custom error"}}`)

	p := &types.RequestContext{
		Host:            uniqueHost,
		Target:          "native",
		BaseChainId:     "999999",
		ChainUUID:       "secret-version",
		ChainId:         "999999-secret-version",
		UnknownChain:    true,
		Method:          rawMethod,
		Start:           time.Now().Add(-5 * time.Millisecond),
		Error:           rawErr,
		ResponseBody:    &jsonrpc.ResponseObject{Error: rawErr},
		TargetNodeAddr:  rawNodeAddr,
		UpstreamRelated: true,
		RequestBodySize: 64,
	}

	pre(c, p)
	post(c, p)

	// RequestContext fields must remain untouched for downstream logging/routing/mirroring.
	require.Equal(t, uniqueHost, p.Host)
	require.Equal(t, types.ProcessorTarget("native"), p.Target)
	require.Equal(t, "999999", p.BaseChainId)
	require.Equal(t, "secret-version", p.ChainUUID)
	require.Equal(t, "999999-secret-version", p.ChainId)
	require.True(t, p.UnknownChain)
	require.Equal(t, rawMethod, p.Method)
	require.Equal(t, rawNodeAddr, p.TargetNodeAddr)
	require.Equal(t, jsonrpc.ErrorCode(777777), p.ResponseBody.Error.Code)

	started := gatherMetricByLabels(t, "jrpcx_rpc_calls_started", map[string]string{
		"host":          string(uniqueHost),
		"target":        "native",
		"chain_id":      "unknown",
		"chain_version": "",
		"method":        "other",
		"sourcedapp":    "other",
	})
	require.NotNil(t, started)
	require.Equal(t, float64(1), started.GetCounter().GetValue())

	failed := gatherMetricByLabels(t, "jrpcx_rpc_calls_failed", map[string]string{
		"host":          string(uniqueHost),
		"target":        "native",
		"chain_id":      "unknown",
		"chain_version": "",
		"method":        "other",
		"status_code":   "0",
		"node_addr":     "other",
	})
	require.NotNil(t, failed)
	require.Equal(t, float64(1), failed.GetCounter().GetValue())

	httpStatus := gatherMetricByLabels(t, "jrpcx_rpc_http_status_code", map[string]string{
		"host":          string(uniqueHost),
		"target":        "native",
		"chain_id":      "unknown",
		"chain_version": "",
		"method":        "other",
		"status_code":   "502",
	})
	require.NotNil(t, httpStatus)
	require.Equal(t, float64(1), httpStatus.GetCounter().GetValue())

	// 2. Batch request preserves empty method on batch metrics and "batch" on HTTP status.
	batchCtx := app.NewContext(0)
	batchCtx.Response.SetStatusCode(http.StatusOK)
	batchData := &types.RequestContext{
		Host:        uniqueHost,
		Target:      "official",
		BaseChainId: "1",
		ChainId:     "1",
		IsBatch:     true,
		Method:      "",
		Start:       time.Now().Add(-2 * time.Millisecond),
	}
	pre(batchCtx, batchData)
	post(batchCtx, batchData)

	batchStatus := gatherMetricByLabels(t, "jrpcx_rpc_http_status_code", map[string]string{
		"host":          string(uniqueHost),
		"target":        "official",
		"chain_id":      "1",
		"chain_version": "",
		"method":        "batch",
		"status_code":   "200",
	})
	require.NotNil(t, batchStatus)
	require.Equal(t, float64(1), batchStatus.GetCounter().GetValue())
}

func TestMetricProcessorsEnforceTupleCapsEndToEnd(t *testing.T) {
	log.InitLogger("error")
	limiter := newMetricLabelLimiter(metricLabelLimits{
		chains:            16,
		chainVersions:     16,
		hosts:             16,
		targets:           8,
		dynamicMethods:    16,
		sourceDapps:       16,
		dynamicErrorCodes: 8,
		nodeAddrs:         16,
		commonTuples:      1,
		methodTuples:      1,
		startedTuples:     1,
		failedTuples:      1,
	})
	pre := updatePreprocessorMetricsHertzWithLimiter(limiter)
	post := updatePostProcessorMetricsHertzWithLimiter(limiter)

	tag := time.Now().UnixNano()
	host1 := types.ProcessorHost(fmt.Sprintf("tuple-h1-%d.example.local", tag))
	host2 := types.ProcessorHost(fmt.Sprintf("tuple-h2-%d.example.local", tag))

	// First request fills the single tuple slot for common/method/started/failed.
	c1 := app.NewContext(0)
	c1.Request.Header.Set(headerDappKey, "dapp-1")
	c1.Response.SetStatusCode(http.StatusOK)
	c1.Response.SetBodyString(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`)
	p1 := &types.RequestContext{
		Host:            host1,
		Target:          "native",
		BaseChainId:     "1",
		ChainId:         "1",
		Method:          "eth_call",
		Start:           time.Now(),
		RequestBodySize: 32,
	}
	pre(c1, p1)
	post(c1, p1)

	// Second distinct tuple overflows common/method/started; it must NOT create a
	// series under host2 and must fold into the "other" overflow bucket instead.
	c2 := app.NewContext(0)
	c2.Request.Header.Set(headerDappKey, "dapp-2")
	c2.Response.SetStatusCode(http.StatusOK)
	c2.Response.SetBodyString(`{"jsonrpc":"2.0","id":2,"result":"0x2"}`)
	p2 := &types.RequestContext{
		Host:            host2,
		Target:          "native",
		BaseChainId:     "56",
		ChainId:         "56",
		Method:          "eth_getBalance",
		Start:           time.Now(),
		RequestBodySize: 32,
	}
	pre(c2, p2)
	post(c2, p2)

	require.NotNil(t, gatherMetricByLabels(t, "jrpcx_rpc_calls_started", map[string]string{
		"host":       string(host1),
		"chain_id":   "1",
		"method":     "eth_call",
		"sourcedapp": "dapp-1",
	}))
	require.Nil(t, gatherMetricByLabels(t, "jrpcx_rpc_calls_started", map[string]string{
		"host": string(host2),
	}), "overflowing started tuple must not create a new series for host2")
	require.Nil(t, gatherMetricByLabels(t, "jrpcx_rpc_calls_finished", map[string]string{
		"host": string(host2),
	}), "overflowing method tuple must not create a new series for host2")
}

func TestGetLatestBlockPreservesBorrowedMethodAndMetricCacheInvalidation(t *testing.T) {
	log.InitLogger("error")
	c := app.NewContext(0)
	// Populate BodyBuffer directly so ParseRequestInto returns a borrowed
	// Method slice backed by c.Request.BodyBuffer(), which SetBody overwrites.
	_, _ = c.Request.BodyBuffer().WriteString(`{"jsonrpc":"2.0","method":"getLatestBlock","params":[],"id":7}`)

	var slot jsonrpc.SingleRequestSlot
	raw, reqs, size, err := jsonrpc.ParseRequestInto(&c.Request, &slot)
	require.NoError(t, err)
	require.Len(t, reqs, 1)

	tag := time.Now().UnixNano()
	hostA := types.ProcessorHost(fmt.Sprintf("mc-a-%d.local", tag))
	hostB := types.ProcessorHost(fmt.Sprintf("mc-b-%d.local", tag))
	pd := &types.RequestContext{
		Host:            hostA,
		Target:          "official",
		BaseChainId:     "1",
		ChainId:         "1",
		RawRequestBody:  raw,
		RequestBody:     reqs,
		Method:          reqs[0].Method,
		RequestBodySize: size,
		Start:           time.Now(),
	}

	hm := NewHeightMap()
	hm.SetHeight("1", (*hexutil.Big)(big.NewInt(16)))
	pre := updatePreprocessorMetricsHertz()
	rewrite := getLatestBlockHertz(hm)
	post := updatePostProcessorMetricsHertz()

	pre(c, pd)
	require.True(t, pd.MetricCache.Valid)
	rewrite(c, pd)
	require.Equal(t, jsonrpc.GetLatestBlock, pd.Method, "SetBody rewrite must not corrupt borrowed processData.Method")

	c.Response.SetStatusCode(http.StatusOK)
	c.Response.SetBodyString(`{"jsonrpc":"2.0","id":7,"result":{"number":"0x10"}}`)
	post(c, pd)

	require.NotNil(t, gatherMetricByLabels(t, "jrpcx_rpc_calls_finished", map[string]string{
		"host":     string(hostA),
		"target":   "official",
		"chain_id": "1",
		"method":   "getLatestBlock",
	}))

	// Mutating Host between pre and post must invalidate MetricCache and record hostB.
	pd.Host = hostB
	pd.Method = "eth_blockNumber"
	post(c, pd)
	require.NotNil(t, gatherMetricByLabels(t, "jrpcx_rpc_calls_finished", map[string]string{
		"host":     string(hostB),
		"target":   "official",
		"chain_id": "1",
		"method":   "eth_blockNumber",
	}))
}

func TestMetricProcessorsFailedTupleOverflowPreservesPerChainAccounting(t *testing.T) {
	log.InitLogger("error")
	limiter := newMetricLabelLimiter(metricLabelLimits{
		chains:            16,
		chainVersions:     16,
		hosts:             16,
		targets:           8,
		dynamicMethods:    16,
		sourceDapps:       16,
		dynamicErrorCodes: 8,
		nodeAddrs:         16,
		commonTuples:      16,
		methodTuples:      16,
		startedTuples:     16,
		failedTuples:      1,
	})
	post := updatePostProcessorMetricsHertzWithLimiter(limiter)

	host := types.ProcessorHost(fmt.Sprintf("fail-acct-%d.example.local", time.Now().UnixNano()))
	rpcErr := &jsonrpc.ErrorObject{Code: -32603, Message: "internal error"}

	for _, nodeAddr := range []string{"node-1:8545", "node-2:8545"} {
		c := app.NewContext(0)
		c.Response.SetStatusCode(http.StatusOK)
		post(c, &types.RequestContext{
			Host:            host,
			Target:          "native",
			BaseChainId:     "42161",
			ChainId:         "42161",
			Method:          "eth_call",
			Start:           time.Now(),
			Error:           rpcErr,
			ResponseBody:    &jsonrpc.ResponseObject{Error: rpcErr},
			TargetNodeAddr:  nodeAddr,
			UpstreamRelated: true,
		})
	}

	totalReq := gatherMetricByLabels(t, "jrpcx_rpc_request", map[string]string{
		"host":     string(host),
		"target":   "native",
		"chain_id": "42161",
	})
	require.NotNil(t, totalReq)
	require.Equal(t, float64(2), totalReq.GetCounter().GetValue())

	failed1 := gatherMetricByLabels(t, "jrpcx_rpc_calls_failed", map[string]string{
		"host":        string(host),
		"target":      "native",
		"chain_id":    "42161",
		"method":      "eth_call",
		"status_code": "-32603",
		"node_addr":   "node-1:8545",
	})
	require.NotNil(t, failed1)
	require.Equal(t, float64(1), failed1.GetCounter().GetValue())

	// Second failure overflowed failedTuples: code and node_addr fold to 0/"other",
	// while host/target/chain_id/method stay intact to match jrpcx_rpc_request.
	failedOverflow := gatherMetricByLabels(t, "jrpcx_rpc_calls_failed", map[string]string{
		"host":        string(host),
		"target":      "native",
		"chain_id":    "42161",
		"method":      "eth_call",
		"status_code": "0",
		"node_addr":   "other",
	})
	require.NotNil(t, failedOverflow)
	require.Equal(t, float64(1), failedOverflow.GetCounter().GetValue())
}
