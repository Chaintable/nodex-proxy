package lb

import (
	"slices"
	"sync"
	"unsafe"

	ejrpc "github.com/Chaintable/nodex-proxy/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lb/selector/random"
	"github.com/Chaintable/nodex-proxy/types"
)

// Only the built-in handlers have a request-scoped borrowing contract.
// Check both slice identity and the original functions, since assigning to
// an element in place changes neither the slice address nor its length.
type builtInHandlers struct {
	selector        *random.Random
	pre, post       *types.ProcessorFuncHertz
	preFns, postFns []types.ProcessorFuncHertz
}

func (lb *LoadBalancer) rememberHandlers(selector *random.Random) {
	lb.builtIn = builtInHandlers{
		selector: selector,
		pre:      unsafe.SliceData(lb.preProcessorsHertz),
		post:     unsafe.SliceData(lb.postProcessorsHertz),
		preFns:   slices.Clone(lb.preProcessorsHertz),
		postFns:  slices.Clone(lb.postProcessorsHertz),
	}
}

func sameProcessor(a, b types.ProcessorFuncHertz) bool {
	// In Go a func variable is a single pointer to its runtime funcval
	// closure record, so pointer equality checks both code and captures
	// without reflect.ValueOf overhead on every RPC request.
	return *(*uintptr)(unsafe.Pointer(&a)) == *(*uintptr)(unsafe.Pointer(&b))
}

func (lb *LoadBalancer) canPoolWorkspace() bool {
	b := &lb.builtIn
	return b.selector != nil && lb.NodeSelector == b.selector && b.selector.UsesDefaultPicker() &&
		len(lb.preProcessorsHertz) == len(b.preFns) && len(lb.postProcessorsHertz) == len(b.postFns) &&
		unsafe.SliceData(lb.preProcessorsHertz) == b.pre && unsafe.SliceData(lb.postProcessorsHertz) == b.post &&
		slices.EqualFunc(lb.preProcessorsHertz, b.preFns, sameProcessor) &&
		slices.EqualFunc(lb.postProcessorsHertz, b.postFns, sameProcessor)
}

func (lb *LoadBalancer) hasKnownChain(baseChainID, chainID string) bool {
	if s, ok := lb.NodeSelector.(interface{ HasChain(string) bool }); ok {
		if s.HasChain(chainID) {
			return true
		}
	} else if lb.NodeSelector != nil {
		nodes, _ := lb.NodeSelector.GetAllNodes(chainID)
		for _, n := range nodes {
			if n != nil {
				return true
			}
		}
	}
	if lb.nodeGens != nil && lb.nodeGens.HasChain(chainID) {
		return true
	}
	if lb.chainVersionRouter.hasRoute(baseChainID, chainID) ||
		lb.HeightMap != nil && lb.HeightMap.GetHeight(chainID) != nil {
		return true
	}
	if lb.MirrorMap != nil {
		if mm, ok := lb.MirrorMap.(interface{ HasChain(string) bool }); ok {
			if mm.HasChain(chainID) {
				return true
			}
		} else if len(lb.MirrorMap.GetMirrorTargets(chainID)) > 0 {
			return true
		}
	}
	if lb.GatewayStrategy != nil {
		if lb.GatewayStrategy.ChainWeights(chainID) != nil {
			return true
		}
		_, ok := lb.GatewayStrategy.GetMethodRoutes(chainID)
		return ok
	}
	return false
}

type requestWorkspace struct {
	rc           types.RequestContext
	one          ejrpc.SingleRequestSlot
	block        blockContextSlot
	parseBlockFn func() *types.BlockContext
}

var workspaces = sync.Pool{New: func() any {
	ws := new(requestWorkspace)
	ws.parseBlockFn = func() *types.BlockContext {
		return parseBlockContextInto(ws.rc.RequestBody, &ws.block)
	}
	return ws
}}

func (ws *requestWorkspace) release() {
	*ws = requestWorkspace{parseBlockFn: ws.parseBlockFn}
	workspaces.Put(ws)
}
