package lb

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/Chaintable/nodex-proxy/discovery"
	ejrpc "github.com/Chaintable/nodex-proxy/jsonrpc"
	jrpc "github.com/Chaintable/nodex-proxy/lb/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lb/lbnode"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/bytedance/sonic"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
)

func legacyNormalizeChainID(chainID string) string {
	chainID = strings.TrimSpace(chainID)
	if chainID == "" {
		return ""
	}
	if chainIDNum, err := parseNumber(chainID); err == nil {
		return fmt.Sprint(chainIDNum)
	}
	return chainID
}

func legacySplitChainIdentifier(chainID string) (string, string, string) {
	trimmed := strings.TrimSpace(chainID)
	if trimmed == "" {
		return "", "", ""
	}
	parts := strings.SplitN(trimmed, "-", 2)
	base := parts[0]
	var uuid string
	if len(parts) == 2 {
		uuid = strings.TrimSpace(parts[1])
	}
	return legacyNormalizeChainID(base), uuid, trimmed
}

func legacyParseBaseChainID(chainID string) (int64, bool) {
	baseChainID, _, _ := legacySplitChainIdentifier(chainID)
	if baseChainID == "" {
		return 0, false
	}
	numericChainID, err := strconv.ParseInt(baseChainID, 10, 64)
	if err != nil {
		return 0, false
	}
	return numericChainID, true
}

func stringAliases(sub, parent string) bool {
	if len(sub) == 0 || len(parent) == 0 {
		return false
	}
	subPtr := uintptr(unsafe.Pointer(unsafe.StringData(sub)))
	parentStart := uintptr(unsafe.Pointer(unsafe.StringData(parent)))
	parentEnd := parentStart + uintptr(len(parent))
	return subPtr >= parentStart && subPtr < parentEnd
}

func TestChainIDHelpersDifferential(t *testing.T) {
	inputs := []string{
		// Canonical decimals
		"0", "1", "56", "137", "8453", "42161",
		// Leading zeros and signs
		"00", "001", "00056", "+01", "+1", "-1", "-0", "-0x1",
		// Hex
		"0x0", "0x1", "0Xa4b1", "0x38", "0x01-v-a", "0X1-beta", "0x", "0x-1", "0xZZ",
		// Version suffixes
		"1-", "42161-v2", "1-v1-extra", "-v1", "--",
		// Whitespace
		"", "   ", " 56 ", " 1 - v2 ", "\t42161\n", " 0x1 - v1 ", " -1 ",
		// Overflow
		"99999999999999999999999999",
		"99999999999999999999999999-v1",
		"0xffffffffffffffffffff",
		"-99999999999999999999999999",
		// Non-numeric
		"eth", "abc-v1", "not-a-chain", "1a", "123abc-v2",
		// Oversized >1024-byte paths
		"42161-" + strings.Repeat("a", 2048),
		strings.Repeat("9", 2048) + "-v1",
		strings.Repeat(" ", 1030) + "56-v2",
		"0x1-" + strings.Repeat("b", 1024),
	}

	for _, in := range inputs {
		require.Equal(t, legacyNormalizeChainID(in), normalizeChainID(in), "normalizeChainID(%q)", in)

		wantBase, wantUUID, wantTrimmed := legacySplitChainIdentifier(in)
		gotBase, gotUUID, gotTrimmed := splitChainIdentifier(in)
		require.Equal(t, wantBase, gotBase, "splitChainIdentifier base(%q)", in)
		require.Equal(t, wantUUID, gotUUID, "splitChainIdentifier uuid(%q)", in)
		require.Equal(t, wantTrimmed, gotTrimmed, "splitChainIdentifier trimmed(%q)", in)

		wantNum, wantOK := legacyParseBaseChainID(in)
		gotNum, gotOK := ParseBaseChainID(in)
		require.Equal(t, wantOK, gotOK, "ParseBaseChainID ok(%q)", in)
		require.Equal(t, wantNum, gotNum, "ParseBaseChainID num(%q)", in)
	}

	t.Run("oversized path clones short labels", func(t *testing.T) {
		hugeSuffix := "42161-" + strings.Repeat("a", 2048)
		base, uuid, _ := splitChainIdentifier(hugeSuffix)
		require.Equal(t, "42161", base)
		require.Len(t, uuid, 2048)
		require.NotEqual(t,
			uintptr(unsafe.Pointer(unsafe.StringData(base))),
			uintptr(unsafe.Pointer(unsafe.StringData(hugeSuffix))),
		)
		require.False(t, stringAliases(base, hugeSuffix), "short base must not pin >1024-byte input")

		hugeBase := strings.Repeat("9", 2048) + "-v1"
		base, uuid, _ = splitChainIdentifier(hugeBase)
		require.Len(t, base, 2048)
		require.Equal(t, "v1", uuid)
		require.False(t, stringAliases(uuid, hugeBase), "short uuid must not pin >1024-byte input")

		hugePadded := strings.Repeat(" ", 1030) + "42161-v2"
		base, uuid, _ = splitChainIdentifier(hugePadded)
		require.Equal(t, "42161", base)
		require.Equal(t, "v2", uuid)
		require.False(t, stringAliases(base, hugePadded), "base must not pin >1024-byte padded input")
		require.False(t, stringAliases(uuid, hugePadded), "uuid must not pin >1024-byte padded input")
	})
}

func TestChainIDHelpersZeroAllocs(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping exact zero-allocation check under race detector")
	}
	for _, id := range []string{"1", "56", "42161"} {
		require.Zero(t, testing.AllocsPerRun(100, func() {
			if got := normalizeChainID(id); got != id {
				t.Fatalf("unexpected normalizeChainID(%q)=%q", id, got)
			}
		}), "normalizeChainID(%q)", id)

		require.Zero(t, testing.AllocsPerRun(100, func() {
			base, uuid, trimmed := splitChainIdentifier(id)
			if base != id || uuid != "" || trimmed != id {
				t.Fatalf("unexpected splitChainIdentifier(%q)=(%q,%q,%q)", id, base, uuid, trimmed)
			}
		}), "splitChainIdentifier(%q)", id)

		require.Zero(t, testing.AllocsPerRun(100, func() {
			if _, ok := ParseBaseChainID(id); !ok {
				t.Fatalf("unexpected ParseBaseChainID(%q) failure", id)
			}
		}), "ParseBaseChainID(%q)", id)
	}
}

func TestOwnMethodDoesNotAliasRequestBuffer(t *testing.T) {
	knownMethods := []string{
		string(ejrpc.ContractMultiCall),
		string(ejrpc.GetLatestBlock),
		string(ejrpc.EstimateGas),
		string(ejrpc.SimulateTransactions),
		"getBlockByHeight",
		"eth_call",
		"eth_multiCall",
		"eth_blockNumber",
		"eth_chainId",
		"eth_getBalance",
		"eth_getLogs",
		"eth_getTransactionByHash",
		"eth_getTransactionReceipt",
		"eth_getBlockByNumber",
		"eth_getBlockByHash",
		"eth_getBlockReceipts",
		"eth_getCode",
		"eth_getStorageAt",
		"eth_getTransactionCount",
		"eth_gasPrice",
		"eth_maxPriorityFeePerGas",
		"eth_feeHistory",
		"eth_estimateGas",
		"eth_sendRawTransaction",
		"net_version",
		"web3_clientVersion",
		"debug_traceTransaction",
		"debug_traceCall",
		"debug_traceBlockByNumber",
		"debug_traceBlockByHash",
		"trace_transaction",
		"trace_block",
		"trace_call",
		"pre_traceMany",
	}
	customMethods := []string{
		"custom_rpcMethod",
		"vendor_traceSpecialCall",
		"x_unknown_method_42",
	}

	check := func(t *testing.T, name string) {
		t.Helper()
		buf := []byte(name)
		borrowed := ejrpc.RPCMethod(unsafe.String(unsafe.SliceData(buf), len(buf)))
		owned := ownMethod(borrowed)
		for i := range buf {
			buf[i] = 'X'
		}
		require.Equal(t, ejrpc.RPCMethod(name), owned)
		require.NotEqual(t,
			uintptr(unsafe.Pointer(unsafe.SliceData(buf))),
			uintptr(unsafe.Pointer(unsafe.StringData(string(owned)))),
			"owned method must not alias mutated request buffer",
		)
	}

	for _, m := range knownMethods {
		check(t, m)
	}
	for _, m := range customMethods {
		check(t, m)
	}

	if !raceDetectorEnabled {
		buf := []byte("eth_call")
		borrowed := ejrpc.RPCMethod(unsafe.String(unsafe.SliceData(buf), len(buf)))
		require.Zero(t, testing.AllocsPerRun(100, func() {
			if ownMethod(borrowed) != "eth_call" {
				t.Fatal("unexpected method")
			}
		}), "interned known method must allocate 0")
	}
}

func attrsToMap(attrs []attribute.KeyValue) map[string]string {
	out := make(map[string]string, len(attrs))
	for _, kv := range attrs {
		out[string(kv.Key)] = kv.Value.Emit()
	}
	return out
}

type sourceInspectingSelector struct {
	retryTestSelector
	inspect func(*types.RequestContext)
}

func (s *sourceInspectingSelector) GetNode(rc *types.RequestContext, key string) (*lbnode.Node, error) {
	if s.inspect != nil {
		s.inspect(rc)
	}
	return s.retryTestSelector.GetNode(rc, key)
}

func TestSourceHeadersVisibleToSelectorAndCopySafe(t *testing.T) {
	t.Run("visible in selector without Connection header, value-copy safe, and concurrent-log safe", func(t *testing.T) {
		upstream := httptest.NewServer(jsonRPCResponseHandler(`{"jsonrpc":"2.0","result":"0x1","id":1}`))
		defer upstream.Close()

		var (
			selectorSeen [5]string
			savedCopy    types.RequestContext
			postAttrs    map[string]string
		)
		selector := &sourceInspectingSelector{
			retryTestSelector: retryTestSelector{
				state: nodeFromTestServer(t, "state", upstream, discovery.NodeTypeState),
			},
			inspect: func(rc *types.RequestContext) {
				selectorSeen = [5]string{rc.SourceBiz, rc.SourceHost, rc.SourceIP, rc.SourceEnv, rc.SourceServerVersion}
				savedCopy = *rc
				savedCopy.RawRequestBody = nil
				savedCopy.RequestBody = nil
				savedCopy.SetBlockContextFn(nil)

				// Concurrent read-only logging on RequestContext must be race-free.
				start := make(chan struct{})
				var wg sync.WaitGroup
				wg.Go(func() { <-start; _ = rc.LogField() })
				wg.Go(func() { <-start; _ = rc.LogAttributes() })
				close(start)
				wg.Wait()
			},
		}
		lbi := &LoadBalancer{
			Config:             types.Config{DefaultRPCTimeout: 1000},
			NodeSelector:       selector,
			chainVersionRouter: NewChainVersionRouter(),
			postProcessorsHertz: types.PostProcessorProcessorsHertz{
				func(_ *app.RequestContext, rc *types.RequestContext) {
					postAttrs = attrsToMap(rc.LogAttributes())
				},
			},
		}

		c := app.NewContext(0)
		c.Request.SetRequestURI("http://example.local/1")
		c.Request.Header.SetMethod(consts.MethodPost)
		c.Request.Header.SetContentTypeBytes([]byte("application/json"))
		c.Request.Header.Set(DBKBiz, "openapi")
		c.Request.Header.Set(DBKSourceHost, "client.example.local")
		c.Request.Header.Set(DBKSource, "127.0.0.1")
		c.Request.Header.Set(DBKEnv, "prod")
		c.Request.Header.Set(DBKServerVersion, "v1.2.3")
		c.Request.SetBody([]byte(`{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`))

		lbi.ServeHTTP(context.Background(), c, "1")

		want := [5]string{"openapi", "client.example.local", "127.0.0.1", "prod", "v1.2.3"}
		require.Equal(t, want, selectorSeen, "NodeSelector must immediately observe all five Source* fields")
		require.Equal(t, "openapi", postAttrs["SourceBiz"])
		require.Equal(t, "client.example.local", postAttrs["SourceHost"])
		require.Equal(t, "127.0.0.1", postAttrs["SourceIP"])
		require.Equal(t, "prod", postAttrs["SourceEnv"])
		require.Equal(t, "v1.2.3", postAttrs["SourceServerVersion"])

		// Reusing c.Request for another request must never contaminate savedCopy.
		c.Request.Reset()
		c.Request.Header.Set(DBKBiz, "mutated-biz")
		c.Request.Header.Set(DBKSourceHost, "mutated.example.local")
		c.Request.Header.Set(DBKSource, "127.0.0.2")
		c.Request.Header.Set(DBKEnv, "staging")
		c.Request.Header.Set(DBKServerVersion, "v9.9.9")

		afterAttrs := attrsToMap(savedCopy.LogAttributes())
		require.Equal(t, "openapi", afterAttrs["SourceBiz"])
		require.Equal(t, "client.example.local", afterAttrs["SourceHost"])
		require.Equal(t, "127.0.0.1", afterAttrs["SourceIP"])
		require.Equal(t, "prod", afterAttrs["SourceEnv"])
		require.Equal(t, "v1.2.3", afterAttrs["SourceServerVersion"])
	})

	t.Run("ownSourceHeader does not alias buffer and fast-paths common tokens", func(t *testing.T) {
		for _, tok := range []string{"", "prod", "production", "staging", "dev", "test", "openapi", "blockx", "chaintable", "custom-biz"} {
			buf := []byte(tok)
			got := ownSourceHeader(buf)
			for i := range buf {
				buf[i] = 'X'
			}
			require.Equal(t, tok, got)
		}
		if !raceDetectorEnabled {
			buf := []byte("prod")
			require.Zero(t, testing.AllocsPerRun(100, func() {
				if ownSourceHeader(buf) != "prod" {
					t.Fatal("unexpected ownSourceHeader")
				}
			}))
		}
	})

	t.Run("Connection nominated x-dbk headers survive ReverseProxy stripping", func(t *testing.T) {
		upstreamHeaders := make(chan http.Header, 1)
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case upstreamHeaders <- r.Header.Clone():
			default:
				t.Error("unexpected extra upstream call")
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":"0x1","id":1}`))
		}))
		defer upstream.Close()

		selector := &retryTestSelector{
			state: nodeFromTestServer(t, "state", upstream, discovery.NodeTypeState),
		}
		var postAttrs map[string]string
		lbi := &LoadBalancer{
			Config:             types.Config{DefaultRPCTimeout: 1000},
			NodeSelector:       selector,
			chainVersionRouter: NewChainVersionRouter(),
			postProcessorsHertz: types.PostProcessorProcessorsHertz{
				func(_ *app.RequestContext, rc *types.RequestContext) {
					postAttrs = attrsToMap(rc.LogAttributes())
				},
			},
		}

		c := app.NewContext(0)
		c.Request.SetRequestURI("http://example.local/1")
		c.Request.Header.SetMethod(consts.MethodPost)
		c.Request.Header.SetContentTypeBytes([]byte("application/json"))
		c.Request.Header.Set(DBKBiz, "biz-conn")
		c.Request.Header.Set(DBKSourceHost, "conn.example.local")
		c.Request.Header.Set(DBKSource, "127.0.0.1")
		c.Request.Header.Set(DBKEnv, "prod")
		c.Request.Header.Set(DBKServerVersion, "v2.0.0")
		c.Request.Header.AddArgBytes([]byte("Connection"), []byte("x-dbk-biz, x-dbk-source"), protocol.ArgsHasValue)
		c.Request.SetBody([]byte(`{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`))

		lbi.ServeHTTP(context.Background(), c, "1")

		select {
		case gotHdr := <-upstreamHeaders:
			require.Empty(t, gotHdr.Get(DBKBiz))
			require.Empty(t, gotHdr.Get(DBKSource))
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for upstream request")
		}

		require.Equal(t, "biz-conn", postAttrs["SourceBiz"])
		require.Equal(t, "conn.example.local", postAttrs["SourceHost"])
		require.Equal(t, "127.0.0.1", postAttrs["SourceIP"])
		require.Equal(t, "prod", postAttrs["SourceEnv"])
		require.Equal(t, "v2.0.0", postAttrs["SourceServerVersion"])
	})
}

func sonicNativeJITAvailable() bool {
	var probe struct {
		Error *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	sample := `{"jsonrpc":"2.0","id":1,"result":"` + strings.Repeat("a", 8192) + `","error":{"code":-39006}}`
	// Warm Sonic type cache once; under encoding/json fallback (e.g. Go 1.27+),
	// UnmarshalString allocates []byte(sample) + scanner state (> 10 allocs).
	_ = sonic.UnmarshalString(sample, &probe)
	return testing.AllocsPerRun(20, func() {
		probe.Error = nil
		_ = sonic.UnmarshalString(sample, &probe)
	}) <= 4
}

func make256KiBMixedBatch() []byte {
	largeResult := `{"jsonrpc":"2.0","id":1,"result":"0x` + strings.Repeat("0123456789abcdef", 16384) + `"}`
	errState := `{"jsonrpc":"2.0","id":2,"error":{"code":-39006,"message":"state block not found"}}`
	errNative := `{"jsonrpc":"2.0","id":3,"error":{"code":-39008,"message":"cosmos precompile"}}`
	return []byte("[" + largeResult + "," + errState + "," + errNative + "]")
}

func make256KiBNestedErrorResponse() []byte {
	pad := strings.Repeat("ab", 128*1024)
	return []byte(`{"jsonrpc":"2.0","id":1,"result":{"error":"execution reverted","code":-39006,"blob":"0x` + pad + `"}}`)
}

func TestParseRPCErrorCodesZeroCopy(t *testing.T) {
	lbi := &LoadBalancer{}

	cases := []struct {
		name      string
		body      []byte
		wantCodes []int
	}{
		{
			name:      "256KiB mixed batch",
			body:      make256KiBMixedBatch(),
			wantCodes: []int{types.StateBlockNotFound, types.CosmosPrecompile},
		},
		{
			name:      "256KiB nested error inside result",
			body:      make256KiBNestedErrorResponse(),
			wantCodes: nil,
		},
		{
			name:      "capitalized Error and Code keys",
			body:      []byte(`{"jsonrpc":"2.0","Error":{"Code":-39006,"Message":"state block not found"},"id":1}`),
			wantCodes: []int{types.StateBlockNotFound},
		},
		{
			name:      "error null",
			body:      []byte(`{"jsonrpc":"2.0","error":null,"id":1}`),
			wantCodes: nil,
		},
		{
			name:      "error empty object",
			body:      []byte(`{"jsonrpc":"2.0","error":{},"id":1}`),
			wantCodes: []int{0},
		},
		{
			name:      "state block not found -39006",
			body:      []byte(`{"jsonrpc":"2.0","error":{"code":-39006,"message":"missing"},"id":1}`),
			wantCodes: []int{types.StateBlockNotFound},
		},
		{
			name:      "invalid block id -39007",
			body:      []byte(`{"jsonrpc":"2.0","error":{"code":-39007,"message":"invalid block id"},"id":1}`),
			wantCodes: []int{types.InvalidBlockID},
		},
		{
			name:      "cosmos precompile -39008",
			body:      []byte(`{"jsonrpc":"2.0","error":{"code":-39008,"message":"cosmos precompile"},"id":1}`),
			wantCodes: []int{types.CosmosPrecompile},
		},
		{
			name:      "malformed single JSON with error",
			body:      []byte(`{"jsonrpc":"2.0","error":{"code":`),
			wantCodes: nil,
		},
		{
			name:      "malformed batch JSON with error",
			body:      []byte(`[{"jsonrpc":"2.0","error":{"code":`),
			wantCodes: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := append([]byte(nil), tc.body...)
			codes := lbi.parseRPCErrorCodes(buf, &types.RequestContext{})
			// Overwrite buffer after return to verify returned codes never alias it.
			for i := range buf {
				buf[i] = 'X'
			}
			require.Len(t, codes, len(tc.wantCodes))
			for _, want := range tc.wantCodes {
				require.True(t, codes.Has(want), "expected code %d", want)
			}
		})
	}

	t.Run("bounded allocation count on 256KiB mixed batch", func(t *testing.T) {
		if raceDetectorEnabled || !sonicNativeJITAvailable() {
			t.Skip("skipping Sonic-native allocation check under race detector or encoding/json fallback")
		}
		prevProcs := runtime.GOMAXPROCS(1)
		defer runtime.GOMAXPROCS(prevProcs)

		body := make256KiBMixedBatch()
		var mem0, mem1 runtime.MemStats
		// Warm Sonic JIT decoder and per-P parser pool before measuring steady-state allocations.
		_ = lbi.parseRPCErrorCodes(body, &types.RequestContext{})
		runtime.ReadMemStats(&mem0)
		const runs = 50
		for range runs {
			var rc types.RequestContext
			codes := lbi.parseRPCErrorCodes(body, &rc)
			if !codes.Has(types.StateBlockNotFound) || !codes.Has(types.CosmosPrecompile) {
				t.Fatal("missing expected error codes")
			}
		}
		runtime.ReadMemStats(&mem1)
		bytesPerOp := (mem1.TotalAlloc - mem0.TotalAlloc) / runs
		require.Less(t, bytesPerOp, uint64(4096),
			"zero-copy parseRPCErrorCodes on 256KiB batch must allocate < 4 KiB (got %d B/op)", bytesPerOp)
	})
}

func BenchmarkChainIDHelpers(b *testing.B) {
	b.Run("normalizeChainID", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = normalizeChainID("42161")
		}
	})
	b.Run("splitChainIdentifier", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _, _ = splitChainIdentifier("42161")
		}
	})
	b.Run("ParseBaseChainID", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = ParseBaseChainID("42161")
		}
	})
}

func BenchmarkParseRPCErrorCodesMixedBatch256KiB(b *testing.B) {
	lbi := &LoadBalancer{}
	body := make256KiBMixedBatch()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var rc types.RequestContext
		_ = lbi.parseRPCErrorCodes(body, &rc)
	}
}

func BenchmarkResponseProcessingNestedError256KiB(b *testing.B) {
	cfg := types.DefaultConfig()
	parseResponse := jrpc.GetPostProcessorHertz(&cfg)[0]
	body := make256KiBNestedErrorResponse()
	lbi := &LoadBalancer{}
	c := app.NewContext(0)
	c.Response.SetBody(body)
	c.Response.Header.SetContentType("application/json")
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var rc types.RequestContext
		lbi.parseRPCErrorCodes(c.Response.Body(), &rc)
		parseResponse(c, &rc)
	}
}
