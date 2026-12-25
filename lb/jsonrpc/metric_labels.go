package jsonrpc

import (
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Chaintable/nodex-proxy/jsonrpc"
	"github.com/Chaintable/nodex-proxy/types"
)

const (
	metricLabelOther   = "other"
	metricLabelUnknown = "unknown"
	metricLabelBatch   = "batch"

	maxMetricChains            = 1024
	maxMetricChainVersions     = 1024
	maxMetricHosts             = 128
	maxMetricTargets           = 32
	maxDynamicMetricMethods    = 128
	maxMetricSourceDapps       = 256
	maxDynamicMetricErrorCodes = 64
	maxMetricNodeAddrs         = 2048

	maxCommonMetricTuples  = 4096
	maxMethodMetricTuples  = 8192
	maxStartedMetricTuples = 16384
	maxFailedMetricTuples  = 8192

	admitShardCount = 64

	fnvOffset32 = 2166136261
	fnvPrime32  = 16777619

	maxMetricChainIDBytes      = 64
	maxMetricChainVersionBytes = 64
	maxMetricHostBytes         = 128
	maxMetricTargetBytes       = 32
	maxMetricMethodBytes       = 64
	maxMetricSourceDappBytes   = 64
	maxMetricNodeAddrBytes     = 128
)

var staticMetricMethods = map[jsonrpc.RPCMethod]jsonrpc.RPCMethod{
	"contractMultiCall":                          "contractMultiCall",
	"getLatestBlock":                             "getLatestBlock",
	"getBlockByHeight":                           "getBlockByHeight",
	"estimateGas":                                "estimateGas",
	"simulateTransactions":                       "simulateTransactions",
	"pre_traceMany":                              "pre_traceMany",
	"eth_accounts":                               "eth_accounts",
	"eth_blobBaseFee":                            "eth_blobBaseFee",
	"eth_blockNumber":                            "eth_blockNumber",
	"eth_call":                                   "eth_call",
	"eth_chainId":                                "eth_chainId",
	"eth_coinbase":                               "eth_coinbase",
	"eth_createAccessList":                       "eth_createAccessList",
	"eth_estimateGas":                            "eth_estimateGas",
	"eth_feeHistory":                             "eth_feeHistory",
	"eth_gasPrice":                               "eth_gasPrice",
	"eth_getAccount":                             "eth_getAccount",
	"eth_getBalance":                             "eth_getBalance",
	"eth_getBlockByHash":                         "eth_getBlockByHash",
	"eth_getBlockByNumber":                       "eth_getBlockByNumber",
	"eth_getBlockReceipts":                       "eth_getBlockReceipts",
	"eth_getBlockTransactionCountByHash":         "eth_getBlockTransactionCountByHash",
	"eth_getBlockTransactionCountByNumber":       "eth_getBlockTransactionCountByNumber",
	"eth_getCode":                                "eth_getCode",
	"eth_getFilterChanges":                       "eth_getFilterChanges",
	"eth_getFilterLogs":                          "eth_getFilterLogs",
	"eth_getHeaderByHash":                        "eth_getHeaderByHash",
	"eth_getHeaderByNumber":                      "eth_getHeaderByNumber",
	"eth_getLogs":                                "eth_getLogs",
	"eth_getProof":                               "eth_getProof",
	"eth_getRawTransactionByBlockHashAndIndex":   "eth_getRawTransactionByBlockHashAndIndex",
	"eth_getRawTransactionByBlockNumberAndIndex": "eth_getRawTransactionByBlockNumberAndIndex",
	"eth_getRawTransactionByHash":                "eth_getRawTransactionByHash",
	"eth_getStorageAt":                           "eth_getStorageAt",
	"eth_getTransactionByBlockHashAndIndex":      "eth_getTransactionByBlockHashAndIndex",
	"eth_getTransactionByBlockNumberAndIndex":    "eth_getTransactionByBlockNumberAndIndex",
	"eth_getTransactionByHash":                   "eth_getTransactionByHash",
	"eth_getTransactionCount":                    "eth_getTransactionCount",
	"eth_getTransactionReceipt":                  "eth_getTransactionReceipt",
	"eth_getUncleByBlockHashAndIndex":            "eth_getUncleByBlockHashAndIndex",
	"eth_getUncleByBlockNumberAndIndex":          "eth_getUncleByBlockNumberAndIndex",
	"eth_getUncleCountByBlockHash":               "eth_getUncleCountByBlockHash",
	"eth_getUncleCountByBlockNumber":             "eth_getUncleCountByBlockNumber",
	"eth_hashrate":                               "eth_hashrate",
	"eth_maxPriorityFeePerGas":                   "eth_maxPriorityFeePerGas",
	"eth_mining":                                 "eth_mining",
	"eth_multiCall":                              "eth_multiCall",
	"eth_newBlockFilter":                         "eth_newBlockFilter",
	"eth_newFilter":                              "eth_newFilter",
	"eth_newPendingTransactionFilter":            "eth_newPendingTransactionFilter",
	"eth_protocolVersion":                        "eth_protocolVersion",
	"eth_sendRawTransaction":                     "eth_sendRawTransaction",
	"eth_simulateV1":                             "eth_simulateV1",
	"eth_syncing":                                "eth_syncing",
	"eth_uninstallFilter":                        "eth_uninstallFilter",
	"net_listening":                              "net_listening",
	"net_peerCount":                              "net_peerCount",
	"net_version":                                "net_version",
	"web3_clientVersion":                         "web3_clientVersion",
	"web3_sha3":                                  "web3_sha3",
	"debug_getBadBlocks":                         "debug_getBadBlocks",
	"debug_getRawBlock":                          "debug_getRawBlock",
	"debug_getRawHeader":                         "debug_getRawHeader",
	"debug_getRawReceipts":                       "debug_getRawReceipts",
	"debug_getRawTransaction":                    "debug_getRawTransaction",
	"debug_storageRangeAt":                       "debug_storageRangeAt",
	"debug_traceBadBlock":                        "debug_traceBadBlock",
	"debug_traceBlock":                           "debug_traceBlock",
	"debug_traceBlockByHash":                     "debug_traceBlockByHash",
	"debug_traceBlockByNumber":                   "debug_traceBlockByNumber",
	"debug_traceCall":                            "debug_traceCall",
	"debug_traceCallMany":                        "debug_traceCallMany",
	"debug_traceTransaction":                     "debug_traceTransaction",
	"trace_block":                                "trace_block",
	"trace_call":                                 "trace_call",
	"trace_callMany":                             "trace_callMany",
	"trace_filter":                               "trace_filter",
	"trace_get":                                  "trace_get",
	"trace_rawTransaction":                       "trace_rawTransaction",
	"trace_replayBlockTransactions":              "trace_replayBlockTransactions",
	"trace_replayTransaction":                    "trace_replayTransaction",
	"trace_transaction":                          "trace_transaction",
	"arbtrace_block":                             "arbtrace_block",
	"arbtrace_call":                              "arbtrace_call",
	"arbtrace_callMany":                          "arbtrace_callMany",
	"arbtrace_filter":                            "arbtrace_filter",
	"arbtrace_get":                               "arbtrace_get",
	"arbtrace_replayBlockTransactions":           "arbtrace_replayBlockTransactions",
	"arbtrace_replayTransaction":                 "arbtrace_replayTransaction",
	"arbtrace_transaction":                       "arbtrace_transaction",
	"txpool_content":                             "txpool_content",
	"txpool_contentFrom":                         "txpool_contentFrom",
	"txpool_inspect":                             "txpool_inspect",
	"txpool_status":                              "txpool_status",
	"ots_getApiLevel":                            "ots_getApiLevel",
	"ots_getBlockDetails":                        "ots_getBlockDetails",
	"ots_getBlockDetailsByHash":                  "ots_getBlockDetailsByHash",
	"ots_getBlockTransactions":                   "ots_getBlockTransactions",
	"ots_getContractCreator":                     "ots_getContractCreator",
	"ots_getHeaderByNumber":                      "ots_getHeaderByNumber",
	"ots_getInternalOperations":                  "ots_getInternalOperations",
	"ots_getTransactionBySenderAndNonce":         "ots_getTransactionBySenderAndNonce",
	"ots_getTransactionError":                    "ots_getTransactionError",
	"ots_hasCode":                                "ots_hasCode",
	"ots_searchTransactionsAfter":                "ots_searchTransactionsAfter",
	"ots_searchTransactionsBefore":               "ots_searchTransactionsBefore",
	"ots_traceTransaction":                       "ots_traceTransaction",
	"bor_getAuthor":                              "bor_getAuthor",
	"bor_getCurrentProposer":                     "bor_getCurrentProposer",
	"bor_getCurrentValidators":                   "bor_getCurrentValidators",
	"bor_getRootHash":                            "bor_getRootHash",
	"bor_getSignersAtHash":                       "bor_getSignersAtHash",
	"optimism_outputAtBlock":                     "optimism_outputAtBlock",
	"optimism_rollupConfig":                      "optimism_rollupConfig",
	"optimism_syncStatus":                        "optimism_syncStatus",
	"zkevm_batchNumber":                          "zkevm_batchNumber",
	"zkevm_consolidatedBlockNumber":              "zkevm_consolidatedBlockNumber",
	"zkevm_getBatchByNumber":                     "zkevm_getBatchByNumber",
	"zkevm_virtualBatchNumber":                   "zkevm_virtualBatchNumber",
	"linea_estimateGas":                          "linea_estimateGas",
	"scroll_getBlockTraceByNumberOrHash":         "scroll_getBlockTraceByNumberOrHash",
}

func shardIndexString(s string) uint32 {
	return hashAddString(fnvOffset32, s) & (admitShardCount - 1)
}

func shardIndexBytes(b []byte) uint32 {
	return hashAddBytes(fnvOffset32, b) & (admitShardCount - 1)
}

func hashAddString(h uint32, s string) uint32 {
	n := len(s)
	if n == 0 {
		return h * fnvPrime32
	}
	sample := uint32(n)*0x9e3779b1 ^ uint32(s[0]) ^ (uint32(s[n-1]) << 8) ^ (uint32(s[n>>1]) << 16)
	h ^= sample
	h *= fnvPrime32
	return h ^ (h >> 16)
}

func hashAddBytes(h uint32, b []byte) uint32 {
	n := len(b)
	if n == 0 {
		return h * fnvPrime32
	}
	sample := uint32(n)*0x9e3779b1 ^ uint32(b[0]) ^ (uint32(b[n-1]) << 8) ^ (uint32(b[n>>1]) << 16)
	h ^= sample
	h *= fnvPrime32
	return h ^ (h >> 16)
}

func hashAddUint64(h uint32, v uint64) uint32 {
	h ^= uint32(v) ^ uint32(v>>32)
	h *= fnvPrime32
	return h ^ (h >> 16)
}

type admitShard struct {
	mu      sync.RWMutex
	entries map[string]string
}

// admitTable bounds distinct dynamic label values per metric dimension.
// 64-way sharding with per-shard RWMutex + in-place lazy maps gives O(N)
// cold-start memory, zero allocations on hits and post-saturation misses,
// and no final-slot race (reading full before RLock and publishing full
// inside the shard write lock after inserting the final key).
type admitTable struct {
	shards [admitShardCount]admitShard
	total  atomic.Int64
	limit  int
	full   atomic.Bool
}

func (t *admitTable) reserveSlot() (admitted bool, becameFull bool) {
	limit := int64(t.limit)
	for {
		cur := t.total.Load()
		if cur >= limit {
			t.full.Store(true)
			return false, false
		}
		if t.total.CompareAndSwap(cur, cur+1) {
			return true, cur+1 >= limit
		}
	}
}

func (t *admitTable) admit(val string) string {
	wasFull := t.full.Load()
	shard := &t.shards[shardIndexString(val)]
	shard.mu.RLock()
	existing, ok := shard.entries[val]
	shard.mu.RUnlock()
	if ok {
		return existing
	}
	if t.limit <= 0 || wasFull {
		return metricLabelOther
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if existing, ok := shard.entries[val]; ok {
		return existing
	}
	admitted, becameFull := t.reserveSlot()
	if !admitted {
		return metricLabelOther
	}
	owned := strings.Clone(val)
	if shard.entries == nil {
		shard.entries = make(map[string]string)
	}
	shard.entries[owned] = owned
	if becameFull {
		t.full.Store(true)
	}
	return owned
}

func (t *admitTable) admitBytes(val []byte) string {
	wasFull := t.full.Load()
	shard := &t.shards[shardIndexBytes(val)]
	shard.mu.RLock()
	existing, ok := shard.entries[string(val)]
	shard.mu.RUnlock()
	if ok {
		return existing
	}
	if t.limit <= 0 || wasFull {
		return metricLabelOther
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if existing, ok := shard.entries[string(val)]; ok {
		return existing
	}
	admitted, becameFull := t.reserveSlot()
	if !admitted {
		return metricLabelOther
	}
	owned := string(val)
	if shard.entries == nil {
		shard.entries = make(map[string]string)
	}
	shard.entries[owned] = owned
	if becameFull {
		t.full.Store(true)
	}
	return owned
}

type tupleShard[K comparable] struct {
	mu      sync.RWMutex
	entries map[K]struct{}
}

// tupleAdmitSet bounds distinct composite keys with 64-way per-shard RWMutex
// in-place maps, O(N) cold-start memory, zero hot-path allocations, and zero
// final-slot races.
type tupleAdmitSet[K comparable] struct {
	shards [admitShardCount]tupleShard[K]
	total  atomic.Int64
	limit  int
	full   atomic.Bool
}

func (s *tupleAdmitSet[K]) reserveSlot() (admitted bool, becameFull bool) {
	limit := int64(s.limit)
	for {
		cur := s.total.Load()
		if cur >= limit {
			s.full.Store(true)
			return false, false
		}
		if s.total.CompareAndSwap(cur, cur+1) {
			return true, cur+1 >= limit
		}
	}
}

func (s *tupleAdmitSet[K]) admit(key K, hash uint32) bool {
	wasFull := s.full.Load()
	shard := &s.shards[hash&(admitShardCount-1)]
	shard.mu.RLock()
	_, ok := shard.entries[key]
	shard.mu.RUnlock()
	if ok {
		return true
	}
	if s.limit <= 0 || wasFull {
		return false
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if _, ok := shard.entries[key]; ok {
		return true
	}
	admitted, becameFull := s.reserveSlot()
	if !admitted {
		return false
	}
	if shard.entries == nil {
		shard.entries = make(map[K]struct{})
	}
	shard.entries[key] = struct{}{}
	if becameFull {
		s.full.Store(true)
	}
	return true
}

type admitErrorCodeTable struct {
	set tupleAdmitSet[jsonrpc.ErrorCode]
}

func (t *admitErrorCodeTable) admit(code jsonrpc.ErrorCode) jsonrpc.ErrorCode {
	if t.set.admit(code, hashAddUint64(fnvOffset32, uint64(code))) {
		return code
	}
	return 0
}

type commonTupleKey struct {
	host         types.ProcessorHost
	target       types.ProcessorTarget
	chainID      string
	chainVersion string
}

func (k commonTupleKey) hash() uint32 {
	h := uint32(fnvOffset32)
	h = hashAddString(h, string(k.host))
	h = hashAddString(h, string(k.target))
	h = hashAddString(h, k.chainID)
	h = hashAddString(h, k.chainVersion)
	return h
}

type methodTupleKey struct {
	commonTupleKey
	method jsonrpc.RPCMethod
}

func (k methodTupleKey) hash() uint32 {
	return hashAddString(k.commonTupleKey.hash(), string(k.method))
}

type startedTupleKey struct {
	commonTupleKey
	method     jsonrpc.RPCMethod
	sourceDapp string
}

func (k startedTupleKey) hash() uint32 {
	h := hashAddString(k.commonTupleKey.hash(), string(k.method))
	return hashAddString(h, k.sourceDapp)
}

type failedTupleKey struct {
	commonTupleKey
	method          jsonrpc.RPCMethod
	code            jsonrpc.ErrorCode
	upstreamRelated bool
	reason          string
	nodeAddr        string
}

func (k failedTupleKey) hash() uint32 {
	h := hashAddString(k.commonTupleKey.hash(), string(k.method))
	h = hashAddUint64(h, uint64(k.code))
	if k.upstreamRelated {
		h ^= 1
		h *= fnvPrime32
	}
	h = hashAddString(h, k.reason)
	return hashAddString(h, k.nodeAddr)
}

type metricLabelLimits struct {
	chains            int
	chainVersions     int
	hosts             int
	targets           int
	dynamicMethods    int
	sourceDapps       int
	dynamicErrorCodes int
	nodeAddrs         int

	commonTuples  int
	methodTuples  int
	startedTuples int
	failedTuples  int
}

func defaultMetricLabelLimits() metricLabelLimits {
	return metricLabelLimits{
		chains:            maxMetricChains,
		chainVersions:     maxMetricChainVersions,
		hosts:             maxMetricHosts,
		targets:           maxMetricTargets,
		dynamicMethods:    maxDynamicMetricMethods,
		sourceDapps:       maxMetricSourceDapps,
		dynamicErrorCodes: maxDynamicMetricErrorCodes,
		nodeAddrs:         maxMetricNodeAddrs,
		commonTuples:      maxCommonMetricTuples,
		methodTuples:      maxMethodMetricTuples,
		startedTuples:     maxStartedMetricTuples,
		failedTuples:      maxFailedMetricTuples,
	}
}

// metricLabelLimiter normalizes and bounds Prometheus label dimensions and
// complete vector tuples at the processor boundary without mutating RequestContext fields.
type metricLabelLimiter struct {
	chains        admitTable
	chainVersions admitTable
	hosts         admitTable
	targets       admitTable
	methods       admitTable
	sourceDapps   admitTable
	errorCodes    admitErrorCodeTable
	nodeAddrs     admitTable

	commonTuples  tupleAdmitSet[commonTupleKey]
	methodTuples  tupleAdmitSet[methodTupleKey]
	startedTuples tupleAdmitSet[startedTupleKey]
	failedTuples  tupleAdmitSet[failedTupleKey]
}

func newMetricLabelLimiter(limits metricLabelLimits) *metricLabelLimiter {
	if limits.commonTuples <= 0 {
		limits.commonTuples = maxCommonMetricTuples
	}
	if limits.methodTuples <= 0 {
		limits.methodTuples = maxMethodMetricTuples
	}
	if limits.startedTuples <= 0 {
		limits.startedTuples = maxStartedMetricTuples
	}
	if limits.failedTuples <= 0 {
		limits.failedTuples = maxFailedMetricTuples
	}
	return &metricLabelLimiter{
		chains:        admitTable{limit: limits.chains},
		chainVersions: admitTable{limit: limits.chainVersions},
		hosts:         admitTable{limit: limits.hosts},
		targets:       admitTable{limit: limits.targets},
		methods:       admitTable{limit: limits.dynamicMethods},
		sourceDapps:   admitTable{limit: limits.sourceDapps},
		errorCodes:    admitErrorCodeTable{set: tupleAdmitSet[jsonrpc.ErrorCode]{limit: limits.dynamicErrorCodes}},
		nodeAddrs:     admitTable{limit: limits.nodeAddrs},
		commonTuples:  tupleAdmitSet[commonTupleKey]{limit: limits.commonTuples},
		methodTuples:  tupleAdmitSet[methodTupleKey]{limit: limits.methodTuples},
		startedTuples: tupleAdmitSet[startedTupleKey]{limit: limits.startedTuples},
		failedTuples:  tupleAdmitSet[failedTupleKey]{limit: limits.failedTuples},
	}
}

func (l *metricLabelLimiter) admitCommonTuple(k commonTupleKey) commonTupleKey {
	if l.commonTuples.admit(k, k.hash()) {
		return k
	}
	return commonTupleKey{
		host:         metricLabelOther,
		target:       metricLabelOther,
		chainID:      metricLabelOther,
		chainVersion: "",
	}
}

func (l *metricLabelLimiter) admitMethodTuple(k methodTupleKey) methodTupleKey {
	if l.methodTuples.admit(k, k.hash()) {
		return k
	}
	foldedMethod := jsonrpc.RPCMethod(metricLabelOther)
	if k.method == "" {
		foldedMethod = ""
	}
	return methodTupleKey{
		commonTupleKey: commonTupleKey{
			host:         metricLabelOther,
			target:       metricLabelOther,
			chainID:      metricLabelOther,
			chainVersion: "",
		},
		method: foldedMethod,
	}
}

func (l *metricLabelLimiter) admitStartedTuple(k startedTupleKey) startedTupleKey {
	mkMethod := k.method
	if mkMethod == metricLabelBatch {
		mkMethod = ""
	}
	mk := methodTupleKey{
		commonTupleKey: k.commonTupleKey,
		method:         mkMethod,
	}
	if !l.methodTuples.admit(mk, mk.hash()) {
		foldedMethod := jsonrpc.RPCMethod(metricLabelOther)
		if k.method == metricLabelBatch {
			foldedMethod = metricLabelBatch
		}
		return startedTupleKey{
			commonTupleKey: commonTupleKey{
				host:         metricLabelOther,
				target:       metricLabelOther,
				chainID:      metricLabelOther,
				chainVersion: "",
			},
			method:     foldedMethod,
			sourceDapp: metricLabelOther,
		}
	}
	if l.startedTuples.admit(k, k.hash()) {
		return k
	}
	return startedTupleKey{
		commonTupleKey: k.commonTupleKey,
		method:         k.method,
		sourceDapp:     metricLabelOther,
	}
}

func (l *metricLabelLimiter) admitFailedTuple(k failedTupleKey) failedTupleKey {
	if l.failedTuples.admit(k, k.hash()) {
		return k
	}
	// k.commonTupleKey and k.method were already bounded by admitMethodTuple, so
	// preserving them keeps TotalJRPCRequest == CallsFinished + CallsFailed exact
	// per chain/host/target/method while folding extra failure dimensions.
	return failedTupleKey{
		commonTupleKey:  k.commonTupleKey,
		method:          k.method,
		code:            0,
		upstreamRelated: k.upstreamRelated,
		reason:          k.reason,
		nodeAddr:        metricLabelOther,
	}
}

var defaultMetricLabelLimiter = newMetricLabelLimiter(defaultMetricLabelLimits())

func (l *metricLabelLimiter) normalizeChainLabels(processData *types.RequestContext) (string, string) {
	if processData != nil && processData.UnknownChain {
		return metricLabelUnknown, ""
	}
	rawChainID, rawChainVersion := metricChainLabels(processData)

	var chainID string
	switch rawChainID {
	case "":
		chainID = ""
	case metricLabelUnknown:
		chainID = metricLabelUnknown
	default:
		if isPrintableASCIINoSpace(rawChainID, maxMetricChainIDBytes) {
			chainID = l.chains.admit(rawChainID)
		} else {
			chainID = metricLabelOther
		}
	}

	var chainVersion string
	if rawChainVersion != "" {
		if isPrintableASCIINoSpace(rawChainVersion, maxMetricChainVersionBytes) {
			chainVersion = l.chainVersions.admit(rawChainVersion)
		} else {
			chainVersion = metricLabelOther
		}
	}

	return chainID, chainVersion
}

func (l *metricLabelLimiter) normalizeHost(host types.ProcessorHost) types.ProcessorHost {
	raw := string(host)
	if raw == "" {
		return ""
	}
	if isPrintableASCIINoSpace(raw, maxMetricHostBytes) {
		return types.ProcessorHost(l.hosts.admit(raw))
	}
	return types.ProcessorHost(metricLabelOther)
}

func (l *metricLabelLimiter) normalizeTarget(target types.ProcessorTarget) types.ProcessorTarget {
	switch target {
	case "":
		return ""
	case "native":
		return "native"
	case "official":
		return "official"
	}
	raw := string(target)
	if isPrintableASCIINoSpace(raw, maxMetricTargetBytes) {
		return types.ProcessorTarget(l.targets.admit(raw))
	}
	return types.ProcessorTarget(metricLabelOther)
}

func (l *metricLabelLimiter) normalizeMethod(method jsonrpc.RPCMethod) jsonrpc.RPCMethod {
	switch method {
	case "":
		return ""
	case metricLabelUnknown:
		return metricLabelUnknown
	case metricLabelBatch:
		return metricLabelBatch
	}
	if canonical, ok := staticMetricMethods[method]; ok {
		return canonical
	}
	raw := string(method)
	if isValidDynamicMethod(raw) {
		return jsonrpc.RPCMethod(l.methods.admit(raw))
	}
	return jsonrpc.RPCMethod(metricLabelOther)
}

func (l *metricLabelLimiter) normalizeSourceDapp(sourceDapp string) string {
	trimmed := trimASCIIWhitespace(sourceDapp)
	if trimmed == "" {
		return ""
	}
	if isPrintableASCII(trimmed, maxMetricSourceDappBytes) {
		return l.sourceDapps.admit(trimmed)
	}
	return metricLabelOther
}

func (l *metricLabelLimiter) normalizeSourceDappBytes(raw []byte) string {
	start := 0
	for start < len(raw) && isASCIIWhitespace(raw[start]) {
		start++
	}
	end := len(raw)
	for end > start && isASCIIWhitespace(raw[end-1]) {
		end--
	}
	trimmed := raw[start:end]
	if len(trimmed) == 0 {
		return ""
	}
	if len(trimmed) > maxMetricSourceDappBytes {
		return metricLabelOther
	}
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] < 0x20 || trimmed[i] > 0x7e {
			return metricLabelOther
		}
	}
	return l.sourceDapps.admitBytes(trimmed)
}

func (l *metricLabelLimiter) normalizeErrorCode(code jsonrpc.ErrorCode) jsonrpc.ErrorCode {
	if isStaticErrorCode(code) {
		return code
	}
	return l.errorCodes.admit(code)
}

func (l *metricLabelLimiter) normalizeFailureNodeAddr(processData *types.RequestContext) string {
	raw := failureNodeAddr(processData)
	if raw == metricLabelUnknown {
		return metricLabelUnknown
	}
	if isPrintableASCIINoSpace(raw, maxMetricNodeAddrBytes) {
		return l.nodeAddrs.admit(raw)
	}
	return metricLabelOther
}

func normalizeHTTPStatusCode(statusCode int) int {
	if statusCode == 0 {
		return http.StatusOK
	}
	if statusCode >= 100 && statusCode <= 599 {
		return statusCode
	}
	return http.StatusBadGateway
}

func isStaticErrorCode(code jsonrpc.ErrorCode) bool {
	return code == 0 ||
		code == 3 ||
		(code >= -32768 && code <= -32000) ||
		(code >= -39099 && code <= -39000) ||
		(code >= -41099 && code <= -41000) ||
		(code >= 100 && code <= 599)
}

func isPrintableASCIINoSpace(s string, maxLen int) bool {
	if len(s) == 0 || len(s) > maxLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func isPrintableASCII(s string, maxLen int) bool {
	if len(s) == 0 || len(s) > maxLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func isValidDynamicMethod(s string) bool {
	if len(s) == 0 || len(s) > maxMetricMethodBytes {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '.' || b == '-' {
			continue
		}
		return false
	}
	return true
}

func trimASCIIWhitespace(s string) string {
	start := 0
	for start < len(s) && isASCIIWhitespace(s[start]) {
		start++
	}
	end := len(s)
	for end > start && isASCIIWhitespace(s[end-1]) {
		end--
	}
	return s[start:end]
}

func isASCIIWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}
