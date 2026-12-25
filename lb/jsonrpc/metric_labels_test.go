package jsonrpc

import (
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/Chaintable/nodex-proxy/jsonrpc"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/stretchr/testify/require"
)

func TestMetricLabelLimiterUnknownChain(t *testing.T) {
	limiter := newMetricLabelLimiter(metricLabelLimits{chains: 1, chainVersions: 1})

	// UnknownChain bypasses dynamic admission and always maps to ("unknown", "").
	for i := range 5 {
		chainID, chainVersion := limiter.normalizeChainLabels(&types.RequestContext{
			BaseChainId:  fmt.Sprintf("unknown-chain-%d", i),
			ChainId:      fmt.Sprintf("unknown-chain-%d-v1", i),
			ChainUUID:    fmt.Sprintf("ver-%d", i),
			UnknownChain: true,
		})
		require.Equal(t, "unknown", chainID)
		require.Equal(t, "", chainVersion)
	}

	// Dynamic chain and version quota must remain untouched.
	chainID, chainVersion := limiter.normalizeChainLabels(&types.RequestContext{
		BaseChainId: "1",
		ChainUUID:   "v1",
	})
	require.Equal(t, "1", chainID)
	require.Equal(t, "v1", chainVersion)

	// Next distinct chain and version exceed the limit of 1 and fold to "other".
	chainID, chainVersion = limiter.normalizeChainLabels(&types.RequestContext{
		BaseChainId: "56",
		ChainUUID:   "v2",
	})
	require.Equal(t, "other", chainID)
	require.Equal(t, "other", chainVersion)
}

func TestMetricLabelLimiterStaticMethodsNeverStarved(t *testing.T) {
	limiter := newMetricLabelLimiter(metricLabelLimits{dynamicMethods: 8})

	// Flood dynamic methods with 20,000 distinct names.
	for i := range 20_000 {
		_ = limiter.normalizeMethod(jsonrpc.RPCMethod(fmt.Sprintf("custom_method_%d", i)))
	}

	// Verify dynamic cap is strictly respected.
	require.Equal(t, int64(8), limiter.methods.total.Load())
	require.Equal(t, jsonrpc.RPCMethod("other"), limiter.normalizeMethod("custom_method_overflow"))

	// Empty, sentinel, and all static allowlisted methods must never fold to "other".
	require.Equal(t, jsonrpc.RPCMethod(""), limiter.normalizeMethod(""))
	require.Equal(t, jsonrpc.RPCMethod("unknown"), limiter.normalizeMethod("unknown"))
	require.Equal(t, jsonrpc.RPCMethod("batch"), limiter.normalizeMethod("batch"))
	for _, m := range []jsonrpc.RPCMethod{
		"eth_call",
		"contractMultiCall",
		"debug_traceTransaction",
		"getLatestBlock",
		"getBlockByHeight",
		"estimateGas",
		"simulateTransactions",
		"pre_traceMany",
		"trace_transaction",
		"arbtrace_call",
		"ots_traceTransaction",
		"bor_getAuthor",
		"optimism_syncStatus",
		"zkevm_batchNumber",
		"linea_estimateGas",
		"scroll_getBlockTraceByNumberOrHash",
	} {
		require.Equal(t, m, limiter.normalizeMethod(m), "static method %s must not be folded", m)
	}
	for method := range staticMetricMethods {
		require.Equal(t, method, limiter.normalizeMethod(method))
	}
}

func TestMetricLabelLimiterValidationRules(t *testing.T) {
	limiter := newMetricLabelLimiter(metricLabelLimits{
		chains:            4,
		chainVersions:     4,
		hosts:             4,
		targets:           2,
		dynamicMethods:    4,
		sourceDapps:       4,
		dynamicErrorCodes: 2,
		nodeAddrs:         4,
	})

	// Chain ID & version validation.
	c, v := limiter.normalizeChainLabels(nil)
	require.Equal(t, "", c)
	require.Equal(t, "", v)

	c, v = limiter.normalizeChainLabels(&types.RequestContext{BaseChainId: "unknown"})
	require.Equal(t, "unknown", c)
	require.Equal(t, "", v)

	c, v = limiter.normalizeChainLabels(&types.RequestContext{
		BaseChainId: "has space",
		ChainUUID:   "ver\t1",
	})
	require.Equal(t, "other", c)
	require.Equal(t, "other", v)

	c, v = limiter.normalizeChainLabels(&types.RequestContext{
		BaseChainId: strings.Repeat("1", maxMetricChainIDBytes+1),
		ChainUUID:   strings.Repeat("v", maxMetricChainVersionBytes+1),
	})
	require.Equal(t, "other", c)
	require.Equal(t, "other", v)

	// Host validation.
	require.Equal(t, types.ProcessorHost(""), limiter.normalizeHost(""))
	require.Equal(t, types.ProcessorHost("rpc.example.com"), limiter.normalizeHost("rpc.example.com"))
	require.Equal(t, types.ProcessorHost("other"), limiter.normalizeHost("bad host"))
	require.Equal(t, types.ProcessorHost("other"), limiter.normalizeHost("bad\nhost"))
	require.Equal(t, types.ProcessorHost("other"), limiter.normalizeHost(types.ProcessorHost(strings.Repeat("a", maxMetricHostBytes+1))))

	// Target validation: static constants consume no dynamic quota.
	require.Equal(t, types.ProcessorTarget("t1"), limiter.normalizeTarget("t1"))
	require.Equal(t, types.ProcessorTarget("t2"), limiter.normalizeTarget("t2"))
	require.Equal(t, types.ProcessorTarget("other"), limiter.normalizeTarget("t3"))
	require.Equal(t, types.ProcessorTarget(""), limiter.normalizeTarget(""))
	require.Equal(t, types.ProcessorTarget("native"), limiter.normalizeTarget("native"))
	require.Equal(t, types.ProcessorTarget("official"), limiter.normalizeTarget("official"))
	require.Equal(t, types.ProcessorTarget("other"), limiter.normalizeTarget("bad target"))
	require.Equal(t, types.ProcessorTarget("other"), limiter.normalizeTarget(types.ProcessorTarget(strings.Repeat("t", maxMetricTargetBytes+1))))

	// Method validation.
	require.Equal(t, jsonrpc.RPCMethod("my_custom.v1-rc1"), limiter.normalizeMethod("my_custom.v1-rc1"))
	require.Equal(t, jsonrpc.RPCMethod("other"), limiter.normalizeMethod("eth/call"))
	require.Equal(t, jsonrpc.RPCMethod("other"), limiter.normalizeMethod("eth call"))
	require.Equal(t, jsonrpc.RPCMethod("other"), limiter.normalizeMethod(jsonrpc.RPCMethod(strings.Repeat("m", maxMetricMethodBytes+1))))

	// SourceDapp validation.
	require.Equal(t, "", limiter.normalizeSourceDapp("   \t\r\n  "))
	require.Equal(t, "My Dapp 1.0", limiter.normalizeSourceDapp("  My Dapp 1.0 \t"))
	require.Equal(t, "other", limiter.normalizeSourceDapp("bad\x00dapp"))
	require.Equal(t, "other", limiter.normalizeSourceDapp("dapp-\xff"))
	require.Equal(t, "other", limiter.normalizeSourceDapp(strings.Repeat("d", maxMetricSourceDappBytes+1)))

	// ErrorCode validation.
	require.Equal(t, jsonrpc.ErrorCode(10001), limiter.normalizeErrorCode(10001))
	require.Equal(t, jsonrpc.ErrorCode(10002), limiter.normalizeErrorCode(10002))
	require.Equal(t, jsonrpc.ErrorCode(0), limiter.normalizeErrorCode(10003))
	require.Equal(t, jsonrpc.ErrorCode(10001), limiter.normalizeErrorCode(10001))
	for _, staticCode := range []jsonrpc.ErrorCode{
		0, 3, -32768, -32603, -32000, -39099, -39000, -41099, -41002, -41000, 100, 429, 599,
	} {
		require.Equal(t, staticCode, limiter.normalizeErrorCode(staticCode))
	}

	// Failure nodeAddr validation.
	require.Equal(t, "unknown", limiter.normalizeFailureNodeAddr(nil))
	require.Equal(t, "unknown", limiter.normalizeFailureNodeAddr(&types.RequestContext{}))
	require.Equal(t, "unknown", limiter.normalizeFailureNodeAddr(&types.RequestContext{TargetNodeAddr: "  "}))
	require.Equal(t, "unknown", limiter.normalizeFailureNodeAddr(&types.RequestContext{TargetNodeAddr: "unknown"}))
	require.Equal(t, "node-a:8545", limiter.normalizeFailureNodeAddr(&types.RequestContext{TargetNodeAddr: "node-a:8545"}))
	require.Equal(t, "other", limiter.normalizeFailureNodeAddr(&types.RequestContext{TargetNodeAddr: "node a:8545"}))
	require.Equal(t, "other", limiter.normalizeFailureNodeAddr(&types.RequestContext{TargetNodeAddr: strings.Repeat("n", maxMetricNodeAddrBytes+1)}))

	// HTTP status code validation.
	require.Equal(t, http.StatusOK, normalizeHTTPStatusCode(0))
	require.Equal(t, http.StatusContinue, normalizeHTTPStatusCode(100))
	require.Equal(t, http.StatusOK, normalizeHTTPStatusCode(200))
	require.Equal(t, 599, normalizeHTTPStatusCode(599))
	require.Equal(t, http.StatusBadGateway, normalizeHTTPStatusCode(-1))
	require.Equal(t, http.StatusBadGateway, normalizeHTTPStatusCode(99))
	require.Equal(t, http.StatusBadGateway, normalizeHTTPStatusCode(600))
	require.Equal(t, http.StatusBadGateway, normalizeHTTPStatusCode(999))
}

func TestAdmitTableFullMissDoesNotLockAndClonesStrings(t *testing.T) {
	table := admitTable{limit: 1}
	backing := []byte("prefix-admitted-key-suffix")
	borrowed := unsafe.String(&backing[7], len("admitted-key"))
	admitted := table.admit(borrowed)
	require.Equal(t, "admitted-key", admitted)
	// Mutating the source buffer must not affect the stored canonical string.
	for i := range backing {
		backing[i] = 'X'
	}
	require.Equal(t, "admitted-key", admitted)
	require.Equal(t, "admitted-key", table.admit("admitted-key"))

	// Once full, misses must not attempt to acquire the shard write lock.
	overflowShard := &table.shards[shardIndexString("overflow-key")]
	overflowShard.mu.RLock()
	defer overflowShard.mu.RUnlock()
	done := make(chan string, 1)
	go func() {
		done <- table.admit("overflow-key")
	}()
	select {
	case got := <-done:
		require.Equal(t, "other", got)
	case <-time.After(5 * time.Second):
		t.Fatal("full admitTable miss blocked on shard write lock")
	}
	require.Equal(t, "admitted-key", table.admit("admitted-key"))
}

func TestNormalizeSourceDappStringAndBytesShareShard(t *testing.T) {
	limiter := newMetricLabelLimiter(metricLabelLimits{sourceDapps: 1})
	require.Equal(t, "wallet", limiter.normalizeSourceDapp("wallet"))
	require.Equal(t, "wallet", limiter.normalizeSourceDappBytes([]byte("wallet")))
	require.Equal(t, "wallet", limiter.normalizeSourceDappBytes([]byte("  wallet\t")))
	require.Equal(t, "other", limiter.normalizeSourceDappBytes([]byte("another-dapp")))

	// Reverse order: admit via bytes first, then look up via string.
	limiter2 := newMetricLabelLimiter(metricLabelLimits{sourceDapps: 1})
	require.Equal(t, "wallet", limiter2.normalizeSourceDappBytes([]byte("wallet")))
	require.Equal(t, "wallet", limiter2.normalizeSourceDapp("wallet"))
	require.Equal(t, "other", limiter2.normalizeSourceDapp("another-dapp"))
}

func TestColdAdmissionStartedTuplesBoundedMemory(t *testing.T) {
	limiter := newMetricLabelLimiter(defaultMetricLabelLimits())
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	for i := range maxStartedMetricTuples {
		_ = limiter.admitStartedTuple(startedTupleKey{
			commonTupleKey: commonTupleKey{
				host:         "rpc.example.local",
				target:       "native",
				chainID:      fmt.Sprintf("%d", i%64),
				chainVersion: "v1",
			},
			method:     "eth_call",
			sourceDapp: fmt.Sprintf("dapp-%d", i),
		})
	}

	runtime.ReadMemStats(&after)
	allocBytes := after.TotalAlloc - before.TotalAlloc
	require.Less(t, allocBytes, uint64(15<<20),
		"cold admission of %d startedTuples allocated %d bytes, expected < 15 MiB", maxStartedMetricTuples, allocBytes)
}

func TestAdmitTableNoFinalSlotRace(t *testing.T) {
	const (
		trials  = 200
		workers = 16
	)
	for range trials {
		table := admitTable{limit: 1}
		start := make(chan struct{})
		results := make([]string, workers)
		var wg sync.WaitGroup
		for w := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				results[idx] = table.admit("final-slot-key")
			}(w)
		}
		close(start)
		wg.Wait()
		for _, got := range results {
			require.Equal(t, "final-slot-key", got, "concurrent callers for the final admissible key must never fold to other")
		}
	}

	for range trials {
		set := tupleAdmitSet[commonTupleKey]{limit: 1}
		key := commonTupleKey{host: "h1", target: "native", chainID: "1", chainVersion: "v1"}
		start := make(chan struct{})
		results := make([]bool, workers)
		var wg sync.WaitGroup
		for w := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				results[idx] = set.admit(key, key.hash())
			}(w)
		}
		close(start)
		wg.Wait()
		for _, ok := range results {
			require.True(t, ok, "concurrent callers for the final admissible tuple must all succeed")
		}
	}
}

func TestMetricLabelLimiterTupleCapsBoundCartesianProduct(t *testing.T) {
	limiter := newMetricLabelLimiter(metricLabelLimits{
		chains:            64,
		chainVersions:     64,
		hosts:             64,
		targets:           16,
		dynamicMethods:    64,
		sourceDapps:       64,
		dynamicErrorCodes: 32,
		nodeAddrs:         64,
		commonTuples:      32,
		methodTuples:      64,
		startedTuples:     256,
		failedTuples:      48,
	})

	// Collect 50 static methods so none are folded by the per-dimension method cap.
	methods := make([]jsonrpc.RPCMethod, 0, 50)
	for m := range staticMetricMethods {
		methods = append(methods, m)
		if len(methods) == 50 {
			break
		}
	}
	require.Len(t, methods, 50)

	// Permute 16 hosts x 32 chains x 50 static methods x 32 dapps = 819,200 combinations.
	hosts := make([]types.ProcessorHost, 16)
	for i := range hosts {
		hosts[i] = types.ProcessorHost(fmt.Sprintf("host-%d.example.local", i))
	}
	chains := make([]string, 32)
	for i := range chains {
		chains[i] = fmt.Sprintf("%d", i+1)
	}
	dapps := make([]string, 32)
	for i := range dapps {
		dapps[i] = fmt.Sprintf("dapp-%d", i)
	}

	seenStarted := make(map[startedTupleKey]struct{}, 300)
	for _, host := range hosts {
		nh := limiter.normalizeHost(host)
		for _, chain := range chains {
			nc, nv := limiter.normalizeChainLabels(&types.RequestContext{BaseChainId: chain})
			common := commonTupleKey{host: nh, target: "native", chainID: nc, chainVersion: nv}
			for _, method := range methods {
				nm := limiter.normalizeMethod(method)
				for _, dapp := range dapps {
					nd := limiter.normalizeSourceDapp(dapp)
					admitted := limiter.admitStartedTuple(startedTupleKey{
						commonTupleKey: common,
						method:         nm,
						sourceDapp:     nd,
					})
					seenStarted[admitted] = struct{}{}
				}
			}
		}
	}
	// When startedTuples (256) overflows, sourceDapp folds to "other" while
	// keeping (common, method) for up to methodTuples (64) pairs, and everything
	// beyond methodTuples folds into the single global overflow bucket (+1).
	require.LessOrEqual(t, len(seenStarted), 256+64+1, "started tuple cap must bound 819,200 Cartesian combinations")
	require.Contains(t, seenStarted, startedTupleKey{
		commonTupleKey: commonTupleKey{host: "other", target: "other", chainID: "other", chainVersion: ""},
		method:         "other",
		sourceDapp:     "other",
	})

	// Use a fresh limiter to verify common, method (including batch empty method
	// preservation), and failed tuple caps independently.
	limiter2 := newMetricLabelLimiter(metricLabelLimits{
		chains:            64,
		chainVersions:     64,
		hosts:             64,
		targets:           16,
		dynamicMethods:    64,
		sourceDapps:       64,
		dynamicErrorCodes: 32,
		nodeAddrs:         64,
		commonTuples:      32,
		methodTuples:      64,
		startedTuples:     256,
		failedTuples:      48,
	})
	seenCommon := make(map[commonTupleKey]struct{}, 40)
	seenMethod := make(map[methodTupleKey]struct{}, 80)
	seenFailed := make(map[failedTupleKey]struct{}, 120)
	for i := range 200 {
		ck := commonTupleKey{
			host:         types.ProcessorHost(fmt.Sprintf("h-%d", i%10)),
			target:       "native",
			chainID:      fmt.Sprintf("%d", i),
			chainVersion: "v1",
		}
		admittedCommon := limiter2.admitCommonTuple(ck)
		seenCommon[admittedCommon] = struct{}{}
		mt := limiter2.admitMethodTuple(methodTupleKey{commonTupleKey: ck, method: "eth_call"})
		seenMethod[mt] = struct{}{}
		seenFailed[limiter2.admitFailedTuple(failedTupleKey{
			commonTupleKey:  mt.commonTupleKey,
			method:          mt.method,
			code:            -32603,
			upstreamRelated: true,
			reason:          "internal_error_other",
			nodeAddr:        fmt.Sprintf("node-%d:8545", i),
		})] = struct{}{}
	}
	require.Equal(t, 32+1, len(seenCommon))
	require.Equal(t, 64+1, len(seenMethod))
	require.LessOrEqual(t, len(seenFailed), 48+64+1)

	// Batch requests (method == "") must keep method == "" even when methodTuples overflows.
	overflowBatch := limiter2.admitMethodTuple(methodTupleKey{
		commonTupleKey: commonTupleKey{host: "overflow-batch", target: "native", chainID: "999", chainVersion: "v1"},
		method:         "",
	})
	require.Equal(t, methodTupleKey{
		commonTupleKey: commonTupleKey{host: "other", target: "other", chainID: "other", chainVersion: ""},
		method:         "",
	}, overflowBatch)

	// Failed tuple overflow must preserve already-admitted (commonTupleKey, method)
	// along with upstreamRelated and reason while folding code and nodeAddr.
	overflowFail := limiter2.admitFailedTuple(failedTupleKey{
		commonTupleKey:  commonTupleKey{host: "h", target: "native", chainID: "1", chainVersion: "v1"},
		method:          "eth_call",
		code:            -32603,
		upstreamRelated: true,
		reason:          "upstream_bad_gateway",
		nodeAddr:        "node-overflow:8545",
	})
	require.Equal(t, failedTupleKey{
		commonTupleKey:  commonTupleKey{host: "h", target: "native", chainID: "1", chainVersion: "v1"},
		method:          "eth_call",
		code:            0,
		upstreamRelated: true,
		reason:          "upstream_bad_gateway",
		nodeAddr:        "other",
	}, overflowFail)
}

func TestMetricLabelLimiterConcurrentHighCardinalityFlood(t *testing.T) {
	limits := metricLabelLimits{
		chains:            32,
		chainVersions:     32,
		hosts:             16,
		targets:           8,
		dynamicMethods:    16,
		sourceDapps:       24,
		dynamicErrorCodes: 12,
		nodeAddrs:         40,
	}
	limiter := newMetricLabelLimiter(limits)

	const (
		workers = 16
		perWork = 1250 // 20,000 total iterations
	)

	var (
		mu             sync.Mutex
		seenChains     = map[string]struct{}{}
		seenVersions   = map[string]struct{}{}
		seenHosts      = map[types.ProcessorHost]struct{}{}
		seenTargets    = map[types.ProcessorTarget]struct{}{}
		seenMethods    = map[jsonrpc.RPCMethod]struct{}{}
		seenDapps      = map[string]struct{}{}
		seenErrorCodes = map[jsonrpc.ErrorCode]struct{}{}
		seenNodeAddrs  = map[string]struct{}{}
	)

	junkPayload := strings.Repeat("\xff\xfe\x00\x07\x1b", 2048) // > 8 KiB invalid UTF-8 + control chars

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			localChains := map[string]struct{}{}
			localVersions := map[string]struct{}{}
			localHosts := map[types.ProcessorHost]struct{}{}
			localTargets := map[types.ProcessorTarget]struct{}{}
			localMethods := map[jsonrpc.RPCMethod]struct{}{}
			localDapps := map[string]struct{}{}
			localCodes := map[jsonrpc.ErrorCode]struct{}{}
			localNodes := map[string]struct{}{}

			for i := range perWork {
				n := workerID*perWork + i
				var (
					chainID  string
					version  string
					host     types.ProcessorHost
					target   types.ProcessorTarget
					method   jsonrpc.RPCMethod
					dapp     string
					errCode  jsonrpc.ErrorCode
					nodeAddr string
				)

				if n%50 == 0 {
					// Mix in invalid UTF-8, control characters, and 8 KiB+ strings.
					chainID = junkPayload
					version = junkPayload
					host = types.ProcessorHost(junkPayload)
					target = types.ProcessorTarget(junkPayload)
					method = jsonrpc.RPCMethod(junkPayload)
					dapp = junkPayload
					errCode = jsonrpc.ErrorCode(900000 + n)
					nodeAddr = junkPayload
				} else {
					chainID = fmt.Sprintf("chain-%d", n)
					version = fmt.Sprintf("ver-%d", n)
					host = types.ProcessorHost(fmt.Sprintf("host-%d.example.local", n))
					target = types.ProcessorTarget(fmt.Sprintf("target-%d", n))
					method = jsonrpc.RPCMethod(fmt.Sprintf("dyn_method_%d", n))
					dapp = fmt.Sprintf("dapp-%d", n)
					errCode = jsonrpc.ErrorCode(50000 + n)
					nodeAddr = fmt.Sprintf("node-%d:8545", n)
				}

				nc, nv := limiter.normalizeChainLabels(&types.RequestContext{
					BaseChainId: chainID,
					ChainUUID:   version,
				})
				localChains[nc] = struct{}{}
				localVersions[nv] = struct{}{}
				localHosts[limiter.normalizeHost(host)] = struct{}{}
				localTargets[limiter.normalizeTarget(target)] = struct{}{}
				localMethods[limiter.normalizeMethod(method)] = struct{}{}
				localDapps[limiter.normalizeSourceDapp(dapp)] = struct{}{}
				localCodes[limiter.normalizeErrorCode(errCode)] = struct{}{}
				localNodes[limiter.normalizeFailureNodeAddr(&types.RequestContext{TargetNodeAddr: nodeAddr})] = struct{}{}
			}

			mu.Lock()
			for k := range localChains {
				seenChains[k] = struct{}{}
			}
			for k := range localVersions {
				seenVersions[k] = struct{}{}
			}
			for k := range localHosts {
				seenHosts[k] = struct{}{}
			}
			for k := range localTargets {
				seenTargets[k] = struct{}{}
			}
			for k := range localMethods {
				seenMethods[k] = struct{}{}
			}
			for k := range localDapps {
				seenDapps[k] = struct{}{}
			}
			for k := range localCodes {
				seenErrorCodes[k] = struct{}{}
			}
			for k := range localNodes {
				seenNodeAddrs[k] = struct{}{}
			}
			mu.Unlock()
		}(w)
	}
	wg.Wait()

	// Each bounded set may contain at most its dynamic cap + 1 ("other" or 0).
	require.LessOrEqual(t, len(seenChains), limits.chains+1)
	require.LessOrEqual(t, len(seenVersions), limits.chainVersions+1)
	require.LessOrEqual(t, len(seenHosts), limits.hosts+1)
	require.LessOrEqual(t, len(seenTargets), limits.targets+1)
	require.LessOrEqual(t, len(seenMethods), limits.dynamicMethods+1)
	require.LessOrEqual(t, len(seenDapps), limits.sourceDapps+1)
	require.LessOrEqual(t, len(seenErrorCodes), limits.dynamicErrorCodes+1)
	require.LessOrEqual(t, len(seenNodeAddrs), limits.nodeAddrs+1)

	require.Contains(t, seenChains, "other")
	require.Contains(t, seenVersions, "other")
	require.Contains(t, seenHosts, types.ProcessorHost("other"))
	require.Contains(t, seenTargets, types.ProcessorTarget("other"))
	require.Contains(t, seenMethods, jsonrpc.RPCMethod("other"))
	require.Contains(t, seenDapps, "other")
	require.Contains(t, seenErrorCodes, jsonrpc.ErrorCode(0))
	require.Contains(t, seenNodeAddrs, "other")

	// Static methods must still pass through un-folded after the flood.
	require.Equal(t, jsonrpc.RPCMethod("eth_call"), limiter.normalizeMethod("eth_call"))
	require.Equal(t, jsonrpc.RPCMethod("contractMultiCall"), limiter.normalizeMethod("contractMultiCall"))
	require.Equal(t, jsonrpc.RPCMethod("debug_traceTransaction"), limiter.normalizeMethod("debug_traceTransaction"))
}

func TestMetricLabelLimiterHotPathZeroAllocs(t *testing.T) {
	limiter := newMetricLabelLimiter(metricLabelLimits{
		chains:            2,
		chainVersions:     2,
		hosts:             2,
		targets:           2,
		dynamicMethods:    2,
		sourceDapps:       2,
		dynamicErrorCodes: 2,
		nodeAddrs:         2,
		commonTuples:      2,
		methodTuples:      2,
		startedTuples:     2,
		failedTuples:      2,
	})
	rc := &types.RequestContext{
		Host:           "rpc.example.local",
		Target:         "native",
		BaseChainId:    "42161",
		ChainId:        "42161-v1",
		ChainUUID:      "v1",
		Method:         "eth_blockNumber",
		TargetNodeAddr: "127.0.0.1:8545",
	}
	dappBytes := []byte("  debank-web  ")
	// Warm the limiter and saturate remaining slots so both hit and full-miss paths are tested.
	c1, v1 := limiter.normalizeChainLabels(rc)
	_, _ = limiter.normalizeChainLabels(&types.RequestContext{BaseChainId: "1", ChainUUID: "v2"})
	h1 := limiter.normalizeHost(rc.Host)
	_ = limiter.normalizeHost("second.example.local")
	_ = limiter.normalizeMethod("custom_method_1")
	_ = limiter.normalizeMethod("custom_method_2")
	d1 := limiter.normalizeSourceDappBytes(dappBytes)
	_ = limiter.normalizeSourceDappBytes([]byte("other-dapp"))
	_ = limiter.normalizeErrorCode(12345)
	_ = limiter.normalizeErrorCode(12346)
	na1 := limiter.normalizeFailureNodeAddr(rc)
	_ = limiter.normalizeFailureNodeAddr(&types.RequestContext{TargetNodeAddr: "127.0.0.2:8545"})

	warmCommon := commonTupleKey{host: h1, target: "native", chainID: c1, chainVersion: v1}
	secondCommon := commonTupleKey{host: "second.example.local", target: "native", chainID: "1", chainVersion: "v2"}
	_ = limiter.admitCommonTuple(warmCommon)
	_ = limiter.admitCommonTuple(secondCommon)
	_ = limiter.admitMethodTuple(methodTupleKey{commonTupleKey: warmCommon, method: "eth_blockNumber"})
	_ = limiter.admitMethodTuple(methodTupleKey{commonTupleKey: secondCommon, method: "eth_blockNumber"})
	_ = limiter.admitStartedTuple(startedTupleKey{commonTupleKey: warmCommon, method: "eth_blockNumber", sourceDapp: d1})
	_ = limiter.admitStartedTuple(startedTupleKey{commonTupleKey: secondCommon, method: "eth_blockNumber", sourceDapp: "other-dapp"})
	_ = limiter.admitFailedTuple(failedTupleKey{commonTupleKey: warmCommon, method: "eth_blockNumber", code: 12345, upstreamRelated: true, reason: "rpc_error_other", nodeAddr: na1})
	_ = limiter.admitFailedTuple(failedTupleKey{commonTupleKey: secondCommon, method: "eth_blockNumber", code: 12346, upstreamRelated: true, reason: "rpc_error_other", nodeAddr: "127.0.0.2:8545"})

	overflowRC := &types.RequestContext{
		Host:           "unseen.example.local",
		Target:         "unseen-target",
		BaseChainId:    "999999",
		ChainUUID:      "unseen-ver",
		Method:         "unseen_method",
		TargetNodeAddr: "127.0.0.99:8545",
	}
	overflowDapp := []byte("unseen-dapp")
	overflowCommon := commonTupleKey{host: "other", target: "native", chainID: "other", chainVersion: "other"}

	allocs := testing.AllocsPerRun(1000, func() {
		c, v := limiter.normalizeChainLabels(rc)
		h := limiter.normalizeHost(rc.Host)
		tg := limiter.normalizeTarget(rc.Target)
		m := limiter.normalizeMethod(rc.Method)
		d := limiter.normalizeSourceDappBytes(dappBytes)
		ec := limiter.normalizeErrorCode(12345)
		na := limiter.normalizeFailureNodeAddr(rc)
		ct := limiter.admitCommonTuple(commonTupleKey{host: h, target: tg, chainID: c, chainVersion: v})
		mt := limiter.admitMethodTuple(methodTupleKey{commonTupleKey: ct, method: m})
		st := limiter.admitStartedTuple(startedTupleKey{commonTupleKey: ct, method: m, sourceDapp: d})
		ft := limiter.admitFailedTuple(failedTupleKey{commonTupleKey: ct, method: m, code: ec, upstreamRelated: true, reason: "rpc_error_other", nodeAddr: na})
		if ct.host == "" || mt.method == "" || st.sourceDapp == "" || ft.nodeAddr == "" {
			t.Fatal("unexpected empty normalized label")
		}

		// Post-saturation misses must also allocate 0 B/op.
		oc, ov := limiter.normalizeChainLabels(overflowRC)
		oh := limiter.normalizeHost(overflowRC.Host)
		om := limiter.normalizeMethod(overflowRC.Method)
		od := limiter.normalizeSourceDappBytes(overflowDapp)
		oec := limiter.normalizeErrorCode(99999)
		ona := limiter.normalizeFailureNodeAddr(overflowRC)
		oct := limiter.admitCommonTuple(overflowCommon)
		omt := limiter.admitMethodTuple(methodTupleKey{commonTupleKey: overflowCommon, method: om})
		ost := limiter.admitStartedTuple(startedTupleKey{commonTupleKey: overflowCommon, method: om, sourceDapp: od})
		oft := limiter.admitFailedTuple(failedTupleKey{commonTupleKey: overflowCommon, method: om, code: oec, upstreamRelated: true, reason: "rpc_error_other", nodeAddr: ona})
		if oc != "other" || ov != "other" || oh != "other" || om != "other" || od != "other" || oec != 0 || ona != "other" ||
			oct.host != "other" || omt.method != "other" || ost.sourceDapp != "other" || oft.nodeAddr != "other" {
			t.Fatal("unexpected overflow result")
		}
	})
	require.Zero(t, allocs, "warm hit and post-saturation miss paths must allocate 0 B/op")
}
