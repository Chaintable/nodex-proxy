package lb

import (
	"bytes"
	"context"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/Chaintable/nodex-proxy/discovery"
	"github.com/Chaintable/nodex-proxy/discovery/etcd"
	ejrpc "github.com/Chaintable/nodex-proxy/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lb/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lb/jsonrpc/metrics"
	"github.com/Chaintable/nodex-proxy/lb/lbnode"
	"github.com/Chaintable/nodex-proxy/lb/selector"
	"github.com/Chaintable/nodex-proxy/lb/selector/random"
	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/Chaintable/nodex-proxy/utils"
	"github.com/bytedance/sonic"
	"github.com/cloudwego/hertz/pkg/app"
	hzclient "github.com/cloudwego/hertz/pkg/app/client"
	hzconfig "github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

type LoadBalancer struct {
	ctx                 context.Context
	Config              types.Config
	HeightMap           jsonrpc.HeightMap
	GatewayStrategy     jsonrpc.GatewayStrategy
	MirrorMap           jsonrpc.MirrorMap
	MirrorLimiter       jsonrpc.MirrorLimiter
	NodeSelector        selector.Strategy
	nodeChannel         <-chan *discovery.TargetNode
	heightChannel       <-chan *discovery.ChainHeight
	gatewayChannel      <-chan *discovery.Gateway
	mirrorChannel       <-chan *discovery.MirrorTarget
	versionChannel      <-chan *discovery.ChainVersion
	preProcessorsHertz  types.PreProcessorProcessorsHertz
	postProcessorsHertz types.PostProcessorProcessorsHertz
	healthChecker       *NodeHealthChecker
	chainVersionRouter  *ChainVersionRouter
	nodeGens            *nodeGenerations
	archiveHashCache    *archiveHashCache
	builtIn             builtInHandlers
}

const (
	DBKBiz           = "x-dbk-biz"
	DBKSourceHost    = "x-dbk-source-host"
	DBKSource        = "x-dbk-source"
	DBKEnv           = "x-dbk-env"
	DBKServerVersion = "x-dbk-server-version"
	NodexNodeType    = "x-nodex-node-type"
)

func NewLoadBalancer(ctx context.Context, config types.Config,
	heightMap jsonrpc.HeightMap,
	mirrorLimiter jsonrpc.MirrorLimiter,
	nodeChannel <-chan *discovery.TargetNode, heightChannel <-chan *discovery.ChainHeight,
	gatewayChannel <-chan *discovery.Gateway, mirrorChannel <-chan *discovery.MirrorTarget,
	versionChannel <-chan *discovery.ChainVersion,
) *LoadBalancer {
	gatewayStrategy := jsonrpc.NewGatewayStrategy()
	mirrorMap := jsonrpc.NewMirrorMap()
	nodeSelector := random.New(utils.PickNodes, gatewayStrategy)
	// All node reverse proxies share one upstream client; its per-host pools
	// survive node upserts so etcd refreshes no longer trigger reconnect storms.
	if err := lbnode.InitSharedClient(
		hzclient.WithMaxConnsPerHost(config.ConnectionPoolSize),
		hzclient.WithMaxIdleConnDuration(time.Duration(config.ConnMaxIdleDuration)*time.Millisecond),
		hzclient.WithMaxConnWaitTimeout(time.Duration(config.ConnMaxWaitTimeout)*time.Millisecond),
		hzclient.WithDialTimeout(time.Duration(config.ConnDialTimeout)*time.Millisecond),
		hzclient.WithClientReadTimeout(time.Duration(config.DefaultRPCTimeout)*time.Millisecond),
		hzclient.WithKeepAlive(true),
	); err != nil {
		log.Error("failed to init shared upstream client, falling back to defaults", err)
	}
	// Create health checker with default timeout values
	healthCheckTimeout := 5 * time.Second
	if config.NodeHealthCheckTimeout > 0 {
		healthCheckTimeout = time.Duration(config.NodeHealthCheckTimeout) * time.Second
	}
	maxWaitTime := 5 * time.Minute
	if config.NodeHealthCheckMaxWait > 0 {
		maxWaitTime = time.Duration(config.NodeHealthCheckMaxWait) * time.Second
	}

	lb := &LoadBalancer{
		ctx:                 ctx,
		Config:              config,
		HeightMap:           heightMap,
		GatewayStrategy:     gatewayStrategy,
		MirrorMap:           mirrorMap,
		MirrorLimiter:       mirrorLimiter,
		NodeSelector:        nodeSelector,
		nodeChannel:         nodeChannel,
		heightChannel:       heightChannel,
		gatewayChannel:      gatewayChannel,
		mirrorChannel:       mirrorChannel,
		versionChannel:      versionChannel,
		preProcessorsHertz:  jsonrpc.GetPreProcessorHertz(&config, heightMap, mirrorMap, mirrorLimiter),
		postProcessorsHertz: jsonrpc.GetPostProcessorHertz(&config),
		healthChecker:       NewNodeHealthChecker(healthCheckTimeout, maxWaitTime),
		chainVersionRouter:  NewChainVersionRouter(),
		nodeGens:            newNodeGenerations(),
		archiveHashCache:    newArchiveHashCache(config.ArchiveHashCacheSize),
	}
	lb.rememberHandlers(nodeSelector)
	return lb
}

func (lb *LoadBalancer) BackgroundRefreshNode() {
	for {
		select {
		case <-lb.ctx.Done():
			return
		case tempNode := <-lb.nodeChannel:
			chainId := tempNode.ChainId
			role := tempNode.NodeType
			changeType := tempNode.ChangeType

			nodeId := nodeIdentity{
				chainId: chainId,
				nodeKey: tempNode.NodeKey,
				native:  tempNode.Source == "native",
			}

			switch changeType {
			case etcd.EVENT_PUT:
				if tempNode.StateType != lbnode.StateAvailable && lb.nodeInPool(nodeId) {
					// A downgrade takes traffic away, so apply it now: an
					// offline node never passes the health check, and waiting
					// on it kept the old available state serving traffic.
					_, _, cleanupCheck := lb.nodeGens.BumpWithContext(lb.ctx, nodeId)
					cleanupCheck()
					lb.applyNodeState(chainId, role, tempNode)
					continue
				}
				// Coalesce identical PUTs while an equivalent check is already
				// queued or running so periodic discovery heartbeats cannot
				// reset a node's probeSem queue position; changed specs and
				// DELETEs still bump the generation and cancel immediately.
				gen, checkCtx, cleanupCheck, coalesced := lb.nodeGens.BumpOrCoalesceWithContext(lb.ctx, nodeId, tempNode)
				if coalesced {
					continue
				}
				// Perform health check in background goroutine
				go func(checkCtx context.Context, cleanup func(), nodeId nodeIdentity, chainId string, role discovery.NodeType, node *discovery.TargetNode, gen uint64) {
					defer cleanup()
					for {
						log.Info("performing health check for new node",
							log.Any("node_key", node.NodeKey),
							log.Any("address", fmt.Sprintf("%s:%d", node.Address, node.Port)),
							log.Any("chain_id", chainId))

						targetNode, err := lb.healthChecker.CheckNodeHealth(checkCtx, node)
						if err != nil {
							if lb.nodeGens.DiscardOrRetryIfCurrent(nodeId, gen) {
								continue
							}
							if errors.Is(err, context.Canceled) {
								log.Info("node health check canceled",
									log.Any("node_key", node.NodeKey),
									log.Any("address", fmt.Sprintf("%s:%d", node.Address, node.Port)),
									log.Any("chain_id", chainId))
								return
							}
							log.Error("node health check failed, node will not be added",
								err,
								log.Any("node_key", node.NodeKey),
								log.Any("address", fmt.Sprintf("%s:%d", node.Address, node.Port)),
								log.Any("chain_id", chainId))
							return
						}

						added := lb.nodeGens.ApplyIfCurrent(nodeId, gen, func() {
							_ = lb.NodeSelector.UpsertNode(lb.ctx, chainId, role, targetNode)
						})
						if !added {
							log.Info("discarding stale health check result, node was updated or removed during check",
								log.Any("node_key", node.NodeKey),
								log.Any("address", targetNode.Addr()),
								log.Any("chain_id", chainId))
							return
						}

						log.Info("node health check passed, added to pool",
							log.Any("node_key", node.NodeKey),
							log.Any("address", targetNode.Addr()),
							log.Any("chain_id", chainId))
						return
					}
				}(checkCtx, cleanupCheck, nodeId, chainId, role, tempNode, gen)

			case etcd.EVENT_DELETE:
				log.Info("removing node from pool",
					log.Any("node_key", tempNode.NodeKey),
					log.Any("address", fmt.Sprintf("%s:%d", tempNode.Address, tempNode.Port)),
					log.Any("chain_id", chainId))
				// Invalidate before anything below can fail: once forgotten,
				// no in-flight health check can re-add the node, and the only
				// path that could re-insert it is a later PUT, which this
				// serial event loop processes after the removal.
				lb.nodeGens.Forget(nodeId)
				targetNode, err := lbnode.New(tempNode.NodeKey, tempNode.Address, tempNode.Port, types.DefaultWeight, role, lbnode.WithSource(tempNode.Source))
				if err != nil {
					log.Error("failed to create node", err)
					continue
				}
				targetNode.SetState(tempNode.StateType)
				_ = lb.NodeSelector.RemoveNode(lb.ctx, chainId, role, targetNode)
			}

		case chainHeight := <-lb.heightChannel:
			lb.HeightMap.SetHeight(chainHeight.ChainId, chainHeight.LatestBlockNumber)
			_ = lb.NodeSelector.UpdateChainHeight(lb.ctx, chainHeight.ChainId, chainHeight.LatestBlockNumber)

		case gateway := <-lb.gatewayChannel:
			chainId := gateway.ChainId

			switch gateway.ChangeType {
			case etcd.EVENT_PUT:
				lb.GatewayStrategy.UpdateGateway(chainId, *gateway)
			case etcd.EVENT_DELETE:
				lb.GatewayStrategy.DeleteGateway(chainId)
			}

		case mirror := <-lb.mirrorChannel:
			if mirror.Deleted {
				mirrorURL := ""
				if mirror.Address != "" && mirror.Port > 0 {
					mirrorURL = mirror.URL()
				}
				jsonrpc.RemoveMirrorTarget(lb.MirrorMap, lb.MirrorLimiter, mirror.ChainId, mirror.AddrKey, mirrorURL)
				log.Info("mirror target deleted",
					log.Any("chainId", mirror.ChainId),
					log.Any("addrKey", mirror.AddrKey))
			} else {
				if !jsonrpc.UpsertMirrorTarget(lb.MirrorMap, lb.MirrorLimiter, mirror.ChainId, mirror.AddrKey, mirror) {
					log.Warn("ignoring invalid mirror target",
						log.Any("chainId", mirror.ChainId),
						log.Any("addrKey", mirror.AddrKey))
					continue
				}
				log.Info("mirror target added",
					log.Any("chainId", mirror.ChainId),
					log.Any("addrKey", mirror.AddrKey),
					log.Any("url", mirror.URL()))
			}
		case version := <-lb.versionChannel:
			lb.handleChainVersionUpdate(version)
		}
	}
}

// nodeInPool reports whether the node is currently in the selector's pool.
func (lb *LoadBalancer) nodeInPool(id nodeIdentity) bool {
	nodes, _ := lb.NodeSelector.GetAllNodes(id.chainId)
	for _, node := range nodes {
		if node.Key() == id.nodeKey && (node.Source() == "native") == id.native {
			return true
		}
	}
	return false
}

// applyNodeState upserts a discovery update without a health check, keeping
// the pooled node's connections.
func (lb *LoadBalancer) applyNodeState(chainId string, role discovery.NodeType, update *discovery.TargetNode) {
	node, err := lbnode.New(update.NodeKey, update.Address, update.Port, update.Weight, role, lbnode.WithSource(update.Source))
	if err != nil {
		log.Error("failed to create node", err)
		return
	}
	node.SetState(update.StateType)
	_ = lb.NodeSelector.UpsertNode(lb.ctx, chainId, role, node)
	log.Info("node state updated without health check",
		log.Any("node_key", update.NodeKey),
		log.Any("address", node.Addr()),
		log.Any("chain_id", chainId),
		log.Any("state", update.StateType))
}

func (lb *LoadBalancer) handleChainVersionUpdate(update *discovery.ChainVersion) {
	if update == nil {
		return
	}
	version := strings.TrimSpace(update.Version)
	switch update.ChangeType {
	case etcd.EVENT_PUT:
		lb.chainVersionRouter.Update(update.ChainId, version)
		if version == "" {
			log.Info("chain version cleared via empty update",
				log.Any("chain_id", update.ChainId))
		} else {
			log.Info("chain version override updated",
				log.Any("chain_id", update.ChainId),
				log.Any("version", version),
				log.Any("target_chain_id", lb.chainVersionRouter.Resolve(update.ChainId)))
		}
	case etcd.EVENT_DELETE:
		lb.chainVersionRouter.Remove(update.ChainId)
		log.Info("chain version override removed",
			log.Any("chain_id", update.ChainId))
	}
}

func parseNumber(s string) (int64, error) {
	s = strings.TrimSpace(s)

	// 判断是否以 "0x" 或 "0X" 开头
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		// 截掉前缀，再以 16 进制解析
		return strconv.ParseInt(s[2:], 16, 64)
	}

	// 否则按 10 进制解析
	return strconv.ParseInt(s, 10, 64)
}

func normalizeChainID(chainID string) string {
	chainID = strings.TrimSpace(chainID)
	if chainID == "" {
		return ""
	}

	// Canonical decimal IDs ("1", "56", "42161", etc.) route verbatim with zero
	// allocations, including values that overflow int64.
	canonical := len(chainID) == 1 || chainID[0] != '0'
	for i := 0; canonical && i < len(chainID); i++ {
		canonical = chainID[i] >= '0' && chainID[i] <= '9'
	}
	if canonical {
		return chainID
	}

	if chainIDNum, err := parseNumber(chainID); err == nil {
		return strconv.FormatInt(chainIDNum, 10)
	}

	return chainID
}

func splitChainIdentifier(chainID string) (string, string, string) {
	trimmed := strings.TrimSpace(chainID)
	if trimmed == "" {
		return "", "", ""
	}

	base, uuid, _ := strings.Cut(trimmed, "-")
	base = normalizeChainID(base)
	uuid = strings.TrimSpace(uuid)
	// Avoid pinning an oversized path string behind short metric labels.
	if len(chainID) > 1024 {
		if len(base) <= 1024 {
			base = strings.Clone(base)
		}
		if len(uuid) <= 1024 {
			uuid = strings.Clone(uuid)
		}
	}

	return base, uuid, trimmed
}

// ParseBaseChainID returns the numeric base chain ID used by process-wide
// consumers such as usage reporting. Version suffixes are discarded and hex
// chain IDs are normalized in the same way as RPC routing.
func ParseBaseChainID(chainID string) (int64, bool) {
	baseChainID, _, _ := strings.Cut(chainID, "-")
	numericChainID, err := parseNumber(baseChainID)
	if err != nil {
		return 0, false
	}
	return numericChainID, true
}

// func (lb *LoadBalancer) ServeHTTP(w http.ResponseWriter, r *http.Request, chainID string) {
func (lb *LoadBalancer) ServeHTTP(ctx context.Context, c *app.RequestContext, chainID string) {
	var requestContext *types.RequestContext
	if lb.canPoolWorkspace() {
		ws := workspaces.Get().(*requestWorkspace)
		defer ws.release()
		initRequestContext(&ws.rc, &c.Request)
		requestContext = lb.parseRequestContext(&ws.rc, &c.Request, &ws.one, ws.parseBlockFn)
	} else {
		requestContext = lb.generateRequestContext(ctx, &c.Request)
	}
	if requestContext.Error != nil {
		if len(requestContext.BatchResponseBody) > 0 {
			c.JSON(consts.StatusOK, requestContext.BatchResponseBody)
			return
		}
		object := requestContext.ResponseBody
		if object == nil {
			object, _ = ejrpc.BadRequest(requestContext.Error)
		}
		requestContext.WriteError(c, consts.StatusOK, object)
		return
	}

	partialPlan, _ := requestContext.PartialBatch.(*partialBatchPlan)

	baseChainID, chainUUID, rawChainID := splitChainIdentifier(chainID)
	if baseChainID == "" {
		object, retErr := ejrpc.BadRequest(errors.New("invalid chain id"))
		requestContext.Error = retErr
		requestContext.ResponseBody = object
		if partialPlan != nil {
			writePartialBatchFailure(c, requestContext, partialPlan, consts.StatusOK, object.Error, 0)
			return
		}
		requestContext.WriteError(c, consts.StatusOK, object)
		return
	}

	var (
		effectiveChainID        string
		resolvedByVersionRouter bool
	)
	if chainUUID == "" {
		effectiveChainID = lb.chainVersionRouter.Resolve(baseChainID)
		resolvedByVersionRouter = effectiveChainID != baseChainID
		if resolvedByVersionRouter && log.DebugEnabled() {
			log.Debug("chain version override applied",
				log.Any("chain_id", baseChainID),
				log.Any("target_chain_id", effectiveChainID))
		}
	} else {
		effectiveChainID = rawChainID
	}

	requestContext.BaseChainId = baseChainID
	requestContext.ChainUUID = chainUUID
	requestContext.ChainId = effectiveChainID
	requestContext.UnknownChain = !resolvedByVersionRouter && !lb.hasKnownChain(baseChainID, effectiveChainID)

	// Pre-processors and Post-processors
	lb.preProcessorsHertz.Call(c, requestContext)
	defer func() {
		if r := recover(); r != nil {
			panic(r)
		}
		lb.postProcessorsHertz.Call(c, requestContext)
	}()
	// If response is already set by pre-processors, return directly
	if len(c.Response.Body()) != 0 {
		if partialPlan != nil {
			callErr := partialBatchCallError(requestContext, "request rejected")
			writePartialBatchFailure(c, requestContext, partialPlan, c.Response.StatusCode(), callErr, 0)
		}
		return
	}

	// For partially valid batches, rewrite the outbound request after
	// pre-processors (so method-denied checks and mirroring ran first) and ask
	// upstream for identity encoding so we can splice the JSON array.
	if partialPlan != nil {
		c.Request.Header.Set("Accept-Encoding", "identity")
		c.Request.SetBody(partialPlan.validBatchPayload)
	}

	// Mark as upstream related request
	requestContext.UpstreamRelated = true

	// Hashes that previously needed archive skip the doomed state attempt.
	cachedArchive := lb.routeCachedArchiveHash(requestContext)

	targetNode, err := lb.chooseTargetNode(requestContext, "")
	if err != nil && cachedArchive {
		// No usable archive node right now: fall back to the normal path.
		requestContext.Archive = false
		targetNode, err = lb.chooseTargetNode(requestContext, "")
	}
	if err != nil {
		writeNoBackend(c, requestContext, err, "no backends available")
		return
	}

	if log.DebugEnabled() {
		log.Debug("Selected target node", log.Any("node", targetNode.Addr()), log.Any("type", targetNode.NodeType), log.Any("chain_id", requestContext.ChainId))
	}

	// If target node is archive, set archive flag
	if targetNode.NodeType == discovery.NodeTypeArchive {
		requestContext.Archive = true
	}

	currentRetryCode := 0
	activeCallCount := 0
	if partialPlan != nil {
		activeCallCount = partialPlan.validCallCount
	}

	evaluateAttempt := func(targetErrCode, sentCalls int) (merged []byte, codes rpcErrorCodes, mergedOK bool) {
		body := c.Response.Body()
		if partialPlan == nil {
			return nil, lb.parseRPCErrorCodes(body, requestContext), false
		}
		if requestContext.Error != nil {
			return nil, nil, false
		}
		status := c.Response.StatusCode()
		if status != 0 && status != consts.StatusOK && !(sentCalls == 0 && status == consts.StatusNoContent) {
			return nil, nil, false
		}
		return mergePartialBatchResponse(partialPlan, body, c.Response.Header.Get("Content-Encoding"), targetErrCode, sentCalls)
	}

	// First attempt with state node
	lb.attemptRequest(ctx, c, requestContext, targetNode)
	responseBody := c.Response.Body()
	if log.DebugEnabled() {
		log.Debug("Response status code", log.Any("status_code", c.Response.StatusCode()), log.Any("response_body_size", len(responseBody)))
	}

	partialMerged, responseErrorCodes, partialMergedOK := evaluateAttempt(currentRetryCode, activeCallCount)

	// Check if response contains error code -39006
	if lb.shouldRetryWithArchive(requestContext, responseErrorCodes) {
		log.Info("Received error code -39006(StateBlockNotFound), retrying with archive node")

		currentRetryCode = types.StateBlockNotFound
		if partialPlan != nil {
			retryPayload, retryCalls := buildPartialBatchRetryPayload(partialPlan, types.StateBlockNotFound)
			if retryCalls > 0 {
				activeCallCount = retryCalls
				c.Request.Header.Set("Accept-Encoding", "identity")
				c.Request.SetBody(retryPayload)
			}
		}

		// Reset response body for retry
		resetResponse(c, requestContext)

		// Retry with archive node
		requestContext.Archive = true

		targetNode, err := lb.chooseTargetNode(requestContext, "")
		if err != nil {
			writeNoBackendForRetry(c, requestContext, err, "no backends available", currentRetryCode)
			return
		}
		if log.DebugEnabled() {
			log.Debug("Selected archive target node", log.Any("node", targetNode.Addr()), log.Any("chain_id", requestContext.ChainId))
		}
		lb.attemptRequest(ctx, c, requestContext, targetNode)
		partialMerged, responseErrorCodes, partialMergedOK = evaluateAttempt(currentRetryCode, activeCallCount)
		lb.rememberArchiveHash(c, requestContext, responseErrorCodes)
	}

	// Retry to nativeNodes when CosmosPrecompile
	if lb.shouldRetryWithNative(requestContext, responseErrorCodes) {
		log.Info("Received error code -39008(CosmosPrecompile), retrying with native node")

		currentRetryCode = types.CosmosPrecompile
		if partialPlan != nil {
			retryPayload, retryCalls := buildPartialBatchRetryPayload(partialPlan, types.CosmosPrecompile)
			if retryCalls > 0 {
				activeCallCount = retryCalls
				c.Request.Header.Set("Accept-Encoding", "identity")
				c.Request.SetBody(retryPayload)
			}
		}

		resetResponse(c, requestContext)
		requestContext.Native = true

		targetNode, err := lb.chooseTargetNode(requestContext, "native")
		if err != nil {
			writeNoBackendForRetry(c, requestContext, err, "no native backends available", currentRetryCode)
			return
		}
		if log.DebugEnabled() {
			log.Debug("Selected native target node", log.Any("node", targetNode.Addr()), log.Any("chain_id", requestContext.ChainId))
		}
		lb.attemptRequest(ctx, c, requestContext, targetNode)
		partialMerged, _, partialMergedOK = evaluateAttempt(currentRetryCode, activeCallCount)
	}

	if partialPlan != nil {
		status := c.Response.StatusCode()
		if requestContext.Error != nil || (status != 0 && status != consts.StatusOK && !(activeCallCount == 0 && status == consts.StatusNoContent)) {
			callErr := partialBatchCallError(requestContext, "upstream error")
			writePartialBatchFailure(c, requestContext, partialPlan, status, callErr, currentRetryCode)
		} else if partialMergedOK {
			setReplacedJSONResponse(c, requestContext, consts.StatusOK, partialMerged)
		} else {
			fallbackErr := &ejrpc.ErrorObject{
				Code:    ejrpc.InternalErrorCode,
				Message: ejrpc.ServerErrorMsg,
				Data:    "invalid upstream batch response",
			}
			requestContext.Error = fallbackErr
			requestContext.ResponseBody = &ejrpc.ResponseObject{
				Jsonrpc: "2.0",
				Error:   fallbackErr,
				ID:      bytes.Clone(jsonNullBytes),
			}
			writePartialBatchFailure(c, requestContext, partialPlan, consts.StatusOK, fallbackErr, currentRetryCode)
		}
	}
}

// writeNoBackend answers a request no node can serve. msg is the error data
// the failure metrics classify on.
func writeNoBackend(c *app.RequestContext, requestContext *types.RequestContext, err error, msg string) {
	writeNoBackendForRetry(c, requestContext, err, msg, 0)
}

func writeNoBackendForRetry(c *app.RequestContext, requestContext *types.RequestContext, err error, msg string, failedTargetErrCode int) {
	log.Error("failed to get node", err, log.Any("reason", msg))
	object, retErr := ejrpc.BadGateway(errors.New(msg))
	requestContext.Error = retErr
	requestContext.ResponseBody = object
	if partialPlan, _ := requestContext.PartialBatch.(*partialBatchPlan); partialPlan != nil {
		writePartialBatchFailure(c, requestContext, partialPlan, consts.StatusOK, object.Error, failedTargetErrCode)
		return
	}
	requestContext.WriteError(c, consts.StatusOK, object)
}

func (lb *LoadBalancer) chooseTargetNode(requestContext *types.RequestContext, requestKey string) (*lbnode.Node, error) {
	if requestContext == nil {
		return nil, errors.New("nil request context")
	}
	requestContext.ClearTargetNode()

	targetNode, err := lb.NodeSelector.GetNode(requestContext, requestKey)
	if err != nil {
		return nil, err
	}
	if targetNode == nil {
		return nil, errors.New("no target node selected")
	}

	requestContext.SetTargetNode(targetNode.Addr())
	return targetNode, nil
}

// upstreamReadTimeout resolves the per-method upstream timeout, falling back
// to the default RPC timeout. Batch requests use the default.
func (lb *LoadBalancer) upstreamReadTimeout(method ejrpc.RPCMethod) time.Duration {
	if t, ok := lb.Config.RPCMethodTimeoutConfig[string(method)]; ok && t > 0 {
		return time.Duration(t) * time.Millisecond
	}
	return time.Duration(lb.Config.DefaultRPCTimeout) * time.Millisecond
}

// resetResponse couples replacement of response bytes with invalidation, including
// branches that fail to choose a node before an upstream attempt starts.
func resetResponse(c *app.RequestContext, requestContext *types.RequestContext) {
	requestContext.ResetResponseErrorKey()
	c.Response.Reset()
}

func (lb *LoadBalancer) attemptRequest(ctx context.Context, c *app.RequestContext, requestContext *types.RequestContext, targetNode *lbnode.Node) {
	// Every upstream attempt owns a fresh filter result, even if a future caller
	// retries without explicitly resetting the Hertz response first.
	requestContext.ResetResponseErrorKey()

	if requestContext != nil && requestContext.Native {
		c.Request.URI().SetPath("/")
	}

	// Without a read timeout a hung backend pins its connection forever and
	// eventually exhausts the pool; the request-level option overrides the
	// shared client's default.
	var method ejrpc.RPCMethod
	if requestContext != nil {
		method = requestContext.Method
	}
	c.Request.SetOptions(hzconfig.WithReadTimeout(lb.upstreamReadTimeout(method)))

	targetNode.ReverseProxy.ServeHTTP(ctx, c)

	if requestContext != nil && requestContext.PartialBatch != nil {
		decodePartialBatchAttemptEncoding(c, requestContext)
	}

	if c.Response.StatusCode() == consts.StatusGatewayTimeout {
		resetResponse(c, requestContext)
		object, retErr := ejrpc.GatewayTimeout(errors.New("reverse proxy gateway timeout"))
		requestContext.Error = retErr
		requestContext.ResponseBody = object
		requestContext.WriteError(c, consts.StatusGatewayTimeout, object)
	} else if c.Response.StatusCode() == consts.StatusBadGateway {
		resetResponse(c, requestContext)
		object, retErr := ejrpc.BadGateway(errors.New("reverse proxy bad gateway"))
		requestContext.Error = retErr
		requestContext.ResponseBody = object
		requestContext.WriteError(c, consts.StatusBadGateway, object)
	}
}

func (lb *LoadBalancer) shouldRetryWithArchive(requestContext *types.RequestContext, responseErrorCodes rpcErrorCodes) bool {
	// If already using archive node, do not retry
	if requestContext == nil || requestContext.Archive {
		return false
	}
	return responseErrorCodes.Has(types.StateBlockNotFound)
}

// routeCachedArchiveHash forces the request onto archive nodes when its block
// hash is one that state nodes recently failed to serve on this chain.
//
// Batches are left alone: their other items (e.g. "latest") would then be
// served from archive's head instead of state's.
func (lb *LoadBalancer) routeCachedArchiveHash(requestContext *types.RequestContext) bool {
	if requestContext == nil || requestContext.Archive || requestContext.Native || requestContext.IsBatch {
		return false
	}
	chainId := requestContext.ChainId
	// Checked before parsing so chains without archive traffic pay nothing.
	if !lb.archiveHashCache.HasChain(chainId) {
		return false
	}
	hash, ok := requestBlockHash(requestContext)
	if !ok || !lb.archiveHashCache.Contains(chainId, hash) {
		return false
	}
	requestContext.Archive = true
	metrics.IncrArchiveHashCache(chainId, "hit")
	if log.DebugEnabled() {
		log.Debug("block hash cached as archive-only, routing to archive",
			log.Any("chain_id", chainId), log.Any("block_hash", hash.Hex()))
	}
	return true
}

// rememberArchiveHash caches the request's block hash after a state node
// returned -39006 and the archive retry served it. Only hashes archive has
// proven it can serve are cached, so a lagging archive never gets pinned.
// Batches are skipped: the parsed block context comes from a single item and
// may not be the one that triggered -39006.
func (lb *LoadBalancer) rememberArchiveHash(c *app.RequestContext, requestContext *types.RequestContext, responseErrorCodes rpcErrorCodes) {
	if lb.archiveHashCache == nil || requestContext == nil || requestContext.IsBatch {
		return
	}
	if c.Response.StatusCode() != consts.StatusOK ||
		responseErrorCodes.Has(types.StateBlockNotFound) ||
		responseErrorCodes.Has(types.InvalidBlockID) {
		return
	}
	hash, ok := requestBlockHash(requestContext)
	if !ok {
		return
	}
	lb.archiveHashCache.Add(requestContext.ChainId, hash)
	metrics.IncrArchiveHashCache(requestContext.ChainId, "add")
}

func (lb *LoadBalancer) shouldRetryWithNative(requestContext *types.RequestContext, responseErrorCodes rpcErrorCodes) bool {
	if requestContext == nil || requestContext.Native {
		return false
	}
	return responseErrorCodes.Has(types.CosmosPrecompile)
}

type rpcErrorCodes map[int]struct{}

func (codes rpcErrorCodes) Has(code int) bool {
	_, ok := codes[code]
	return ok
}

func (lb *LoadBalancer) parseRPCErrorCodes(responseBody []byte, requestContext *types.RequestContext) rpcErrorCodes {
	trimmed := bytes.TrimSpace(responseBody)
	if len(trimmed) == 0 {
		return nil
	}

	// Retry decisions only care about JSON-RPC error codes; a response
	// without an "error" member cannot carry one, so skip the full parse.
	if !requestContext.CachedResponseContainsErrorKey(trimmed) {
		return nil
	}

	type rpcResponse struct {
		Error *struct {
			Code int `json:"code"`
		} `json:"error"`
	}

	// Only integer codes escape. Sonic syntax errors can reference trimmed and
	// are logged synchronously here before the response buffer can be reset.
	defer runtime.KeepAlive(trimmed)
	var codes rpcErrorCodes

	// batch response
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var resps []rpcResponse
		if err := sonic.UnmarshalString(borrowString(trimmed), &resps); err != nil {
			log.Error("failed to unmarshal batch response, err ", err)
			return nil
		}
		for _, r := range resps {
			if r.Error != nil {
				if codes == nil {
					codes = make(rpcErrorCodes)
				}
				codes[r.Error.Code] = struct{}{}
			}
		}
		return codes
	}

	var resp rpcResponse
	if err := sonic.UnmarshalString(borrowString(trimmed), &resp); err != nil {
		log.Error("failed to unmarshal response, err ", err)
		return nil
	}
	if resp.Error != nil {
		codes = rpcErrorCodes{resp.Error.Code: {}}
	}
	return codes
}

func (lb *LoadBalancer) generateRequestContext(ctx context.Context, request *protocol.Request) *types.RequestContext {
	rc := lb.parseRequestContext(lb.beforeProcess(ctx, request), request, nil, nil)
	// Unpooled callers (custom pickers or processors) may retain RequestContext
	// or its lazy BlockContext getter beyond the Hertz request lifecycle, where
	// MaxKeepBodySize reuses the underlying request body buffer.
	if len(rc.RawRequestBody) > 0 {
		rc.RawRequestBody = bytes.Clone(rc.RawRequestBody)
	}
	if len(rc.RequestBody) > 0 {
		ejrpc.OwnRequests(rc.RequestBody)
	}
	return rc
}

func (lb *LoadBalancer) parseRequestContext(requestContext *types.RequestContext, request *protocol.Request, slot *ejrpc.SingleRequestSlot, parseBlock func() *types.BlockContext) *types.RequestContext {
	requestContext.RawRequestBody, requestContext.RequestBody, requestContext.RequestBodySize, requestContext.Error = ejrpc.ParseRequestInto(request, slot)
	if requestContext.Error != nil {
		if errors.Is(requestContext.Error, ejrpc.ErrParseBatch) {
			if rawBody, bodyErr := request.BodyE(); bodyErr == nil && ejrpc.IsBatch(rawBody) && stdjson.Valid(rawBody) {
				requestContext.RawRequestBody = rawBody
				requestContext.RequestBodySize = len(rawBody)
				requestContext.IsBatch = true
				requestContext.Error = nil
				lb.prepareRawBatch(requestContext)
				return requestContext
			}
		}
		return requestContext
	}
	if len(requestContext.RequestBody) == 0 {
		invalidErr := &ejrpc.ErrorObject{
			Code:    ejrpc.InvalidRequestCode,
			Message: ejrpc.InvalidRequestMsg,
			Data:    "request batch must not be empty",
		}
		requestContext.ResponseBody = &ejrpc.ResponseObject{
			Jsonrpc: "2.0",
			Error:   invalidErr,
			ID:      []byte("null"),
		}
		requestContext.Error = invalidErr
		return requestContext
	}
	requestContext.IsBatch = ejrpc.IsBatch(requestContext.RawRequestBody)
	if !requestContext.IsBatch {
		if requestContext.RequestBody[0] == nil {
			invalidErr := &ejrpc.ErrorObject{
				Code:    ejrpc.InvalidRequestCode,
				Message: ejrpc.InvalidRequestMsg,
				Data:    "request must not be nil",
			}
			requestContext.ResponseBody = &ejrpc.ResponseObject{
				Jsonrpc: "2.0",
				Error:   invalidErr,
				ID:      []byte("null"),
			}
			requestContext.Error = invalidErr
			return requestContext
		}
		// The parsed method borrows the request body. Metric series and trace
		// attributes outlive the request, so own it once here.
		requestContext.Method = ownMethod(requestContext.RequestBody[0].Method)
		if requestContext.Error = ejrpc.ValidateRequest(requestContext.RequestBody[0]); requestContext.Error != nil {
			requestContext.ResponseBody, requestContext.Error = ejrpc.BadRequest(requestContext.Error)
		}
	} else {
		lb.prepareParsedBatch(requestContext)
		if requestContext.Error != nil || requestContext.PartialBatch != nil {
			return requestContext
		}
	}

	// Defer params parsing until a node selector actually needs the block
	// context; requests that short-circuit in preprocessors or hit chains
	// without a state/archive split skip it entirely.
	if parseBlock == nil {
		requestBody := requestContext.RequestBody
		parseBlock = func() *types.BlockContext {
			return lb.ParseBlockContext(requestBody)
		}
	}
	requestContext.SetBlockContextFn(parseBlock)
	return requestContext
}

func (lb *LoadBalancer) beforeProcess(ctx context.Context, request *protocol.Request) *types.RequestContext {
	rc := new(types.RequestContext)
	initRequestContext(rc, request)
	return rc
}

func initRequestContext(rc *types.RequestContext, request *protocol.Request) {
	sourceBiz := ownSourceHeader(request.Header.Peek(DBKBiz))
	sourceHost := ownSourceHeader(request.Header.Peek(DBKSourceHost))
	sourceIP := ownSourceHeader(request.Header.Peek(DBKSource))
	sourceEnv := ownSourceHeader(request.Header.Peek(DBKEnv))
	sourceServerVersion := ownSourceHeader(request.Header.Peek(DBKServerVersion))
	useArchive := bytes.Equal(bytes.TrimSpace(request.Header.Peek(NodexNodeType)), []byte("archive"))

	// TODO: add some general metrics
	*rc = types.RequestContext{
		SourceBiz:           sourceBiz,
		SourceHost:          sourceHost,
		SourceIP:            sourceIP,
		SourceEnv:           sourceEnv,
		SourceServerVersion: sourceServerVersion,

		Start:           time.Now(),
		Method:          "unknown",
		Host:            types.ProcessorHost(request.Host()),
		Target:          "native",
		UpstreamRelated: false,
		Archive:         useArchive,
	}
}

func ownSourceHeader(v []byte) string {
	if len(v) == 0 {
		return ""
	}
	switch string(v) {
	case "prod":
		return "prod"
	case "production":
		return "production"
	case "staging":
		return "staging"
	case "dev":
		return "dev"
	case "test":
		return "test"
	case "openapi":
		return "openapi"
	case "blockx":
		return "blockx"
	case "chaintable":
		return "chaintable"
	default:
		return string(v)
	}
}

func ownMethod(m ejrpc.RPCMethod) ejrpc.RPCMethod {
	switch m {
	case ejrpc.ContractMultiCall:
		return ejrpc.ContractMultiCall
	case ejrpc.GetLatestBlock:
		return ejrpc.GetLatestBlock
	case ejrpc.EstimateGas:
		return ejrpc.EstimateGas
	case ejrpc.SimulateTransactions:
		return ejrpc.SimulateTransactions
	case "getBlockByHeight":
		return "getBlockByHeight"
	case "eth_call":
		return "eth_call"
	case "eth_multiCall":
		return "eth_multiCall"
	case "eth_blockNumber":
		return "eth_blockNumber"
	case "eth_chainId":
		return "eth_chainId"
	case "eth_getBalance":
		return "eth_getBalance"
	case "eth_getLogs":
		return "eth_getLogs"
	case "eth_getTransactionByHash":
		return "eth_getTransactionByHash"
	case "eth_getTransactionReceipt":
		return "eth_getTransactionReceipt"
	case "eth_getBlockByNumber":
		return "eth_getBlockByNumber"
	case "eth_getBlockByHash":
		return "eth_getBlockByHash"
	case "eth_getBlockReceipts":
		return "eth_getBlockReceipts"
	case "eth_getCode":
		return "eth_getCode"
	case "eth_getStorageAt":
		return "eth_getStorageAt"
	case "eth_getTransactionCount":
		return "eth_getTransactionCount"
	case "eth_gasPrice":
		return "eth_gasPrice"
	case "eth_maxPriorityFeePerGas":
		return "eth_maxPriorityFeePerGas"
	case "eth_feeHistory":
		return "eth_feeHistory"
	case "eth_estimateGas":
		return "eth_estimateGas"
	case "eth_sendRawTransaction":
		return "eth_sendRawTransaction"
	case "net_version":
		return "net_version"
	case "web3_clientVersion":
		return "web3_clientVersion"
	case "debug_traceTransaction":
		return "debug_traceTransaction"
	case "debug_traceCall":
		return "debug_traceCall"
	case "debug_traceBlockByNumber":
		return "debug_traceBlockByNumber"
	case "debug_traceBlockByHash":
		return "debug_traceBlockByHash"
	case "trace_transaction":
		return "trace_transaction"
	case "trace_block":
		return "trace_block"
	case "trace_call":
		return "trace_call"
	case "pre_traceMany":
		return "pre_traceMany"
	default:
		return ejrpc.RPCMethod(strings.Clone(string(m)))
	}
}

// GetMirrorMap returns the MirrorMap instance for external access
func (lb *LoadBalancer) GetMirrorMap() jsonrpc.MirrorMap {
	return lb.MirrorMap
}

func (lb *LoadBalancer) GetMirrorLimiter() jsonrpc.MirrorLimiter {
	return lb.MirrorLimiter
}
