package random

import (
	"context"
	crand "crypto/rand"
	"fmt"
	"math"
	"math/big"
	mrand "math/rand"
	"reflect"
	"slices"
	"sort"
	"sync"

	"github.com/Chaintable/nodex-proxy/discovery"
	"github.com/Chaintable/nodex-proxy/lb/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lb/lbnode"
	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/Chaintable/nodex-proxy/utils"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

type Random struct {
	archiveNodes    map[string][]*lbnode.Node
	stateNodes      map[string][]*lbnode.Node
	nativeNodes     map[string][]*lbnode.Node
	chainHeight     map[string]*hexutil.Big
	pickNodeFunc    utils.PickNodesFunc
	defaultPicker   bool
	GatewayStrategy jsonrpc.GatewayStrategy
	lock            sync.RWMutex
}

func New(pickNodeFunc utils.PickNodesFunc, gatewayStrategy jsonrpc.GatewayStrategy) *Random {
	if pickNodeFunc == nil {
		pickNodeFunc = utils.PickNodes
	}
	return &Random{
		archiveNodes:    make(map[string][]*lbnode.Node),
		stateNodes:      make(map[string][]*lbnode.Node),
		nativeNodes:     make(map[string][]*lbnode.Node),
		chainHeight:     make(map[string]*hexutil.Big),
		pickNodeFunc:    pickNodeFunc,
		defaultPicker:   reflect.ValueOf(pickNodeFunc).Pointer() == reflect.ValueOf(utils.PickNodes).Pointer(),
		GatewayStrategy: gatewayStrategy,
	}
}

// UsesDefaultPicker reports whether r invokes utils.PickNodes directly.
func (r *Random) UsesDefaultPicker() bool {
	return r != nil && r.defaultPicker
}

func (r *Random) GetNode(ctx *types.RequestContext, requestKey string) (*lbnode.Node, error) {
	r.lock.RLock()
	defer r.lock.RUnlock()

	chainId := ctx.ChainId
	archiveNodes := r.archiveNodes[chainId]
	stateNodes := r.stateNodes[chainId]
	nativeNodes := r.nativeNodes[chainId]
	forceNative := requestKey == "native"

	// The direct call lets escape analysis prove the lazy getter stays on
	// the stack. Custom pickers can retain it and need the indirect call.
	var nodes []*lbnode.Node
	if r.defaultPicker {
		nodes = utils.PickNodes(ctx.GetBlockContext, r.chainHeight[chainId], archiveNodes, stateNodes, nativeNodes, ctx.Archive, forceNative)
	} else {
		nodes = r.pickNodeFunc(ctx.GetBlockContext, r.chainHeight[chainId], archiveNodes, stateNodes, nativeNodes, ctx.Archive, forceNative)
	}
	if len(nodes) == 0 {
		log.Warn(fmt.Sprintf("No nodes available after picking for chain %s: archive_nodes=%d, state_nodes=%d, archive_mode=%v, chain_height=%v",
			chainId, len(archiveNodes), len(stateNodes), ctx.Archive, r.chainHeight[chainId]))
		return nil, utils.NewNoAvailableNodeError(chainId, "no nodes available after picking")
	}

	// filter nodes by method route
	if r.GatewayStrategy != nil && !ctx.IsBatch {
		method := string(ctx.Method)
		originalCount := len(nodes)
		nodes = r.GatewayStrategy.FilterNodesByMethod(chainId, method, nodes)
		if len(nodes) == 0 {
			log.Warn(fmt.Sprintf("No nodes available after method filter for chain %s: method=%s, nodes_before=%d, nodes_after=0",
				chainId, method, originalCount))
			return nil, utils.NewNoAvailableNodeError(chainId, fmt.Sprintf("no nodes available after method filter for method %s", method))
		}
	}

	var weights map[string]int
	if r.GatewayStrategy != nil {
		weights = r.GatewayStrategy.ChainWeights(chainId)
	}
	if node := selectWeightedNode(nodes, weights); node != nil {
		// Shared node: identity fields are immutable and callers only
		// read them, so no per-request copy is needed.
		return node, nil
	}

	log.Warn(fmt.Sprintf("Weight sum is zero for chain %s: nodes_count=%d, weights_count=%d",
		chainId, len(nodes), len(weights)))
	return nil, utils.NewNoAvailableNodeError(chainId, "weight sum is zero, all nodes have zero weight")
}

// resolveNodeWeight performs a read-only lookup into the gateway's shared
// published weights map (which must never be mutated by callers).
func resolveNodeWeight(weights map[string]int, key string) int64 {
	if weight, exists := weights[key]; exists {
		if weight <= 0 {
			return 0
		}
		return int64(weight)
	}
	return int64(types.DefaultWeight)
}

func selectWeightedNode(nodes []*lbnode.Node, weights map[string]int) *lbnode.Node {
	var totalWeight int64
	for _, node := range nodes {
		w := resolveNodeWeight(weights, node.Key())
		if w == 0 {
			continue
		}
		if w > math.MaxInt64-totalWeight {
			return selectWeightedNodeBig(nodes, weights)
		}
		totalWeight += w
	}
	if totalWeight <= 0 {
		return nil
	}

	// targetWeight is uniform in [0, totalWeight); node i owns the half-open
	// range [prefix, prefix+weight), so zero-weight nodes are never picked.
	targetWeight := utils.RangeRandom(0, totalWeight)
	var curWeight int64
	for _, node := range nodes {
		w := resolveNodeWeight(weights, node.Key())
		if w == 0 {
			continue
		}
		curWeight += w
		if curWeight > targetWeight {
			return node
		}
	}
	return nil
}

func selectWeightedNodeBig(nodes []*lbnode.Node, weights map[string]int) *lbnode.Node {
	total := new(big.Int)
	var wBig big.Int
	for _, node := range nodes {
		w := resolveNodeWeight(weights, node.Key())
		if w <= 0 {
			continue
		}
		wBig.SetInt64(w)
		total.Add(total, &wBig)
	}
	if total.Sign() <= 0 {
		return nil
	}
	target, err := crand.Int(crand.Reader, total)
	if err != nil {
		target = new(big.Int).Rand(mrand.New(mrand.NewSource(mrand.Int63())), total)
	}
	cur := new(big.Int)
	for _, node := range nodes {
		w := resolveNodeWeight(weights, node.Key())
		if w <= 0 {
			continue
		}
		wBig.SetInt64(w)
		cur.Add(cur, &wBig)
		if cur.Cmp(target) > 0 {
			return node
		}
	}
	return nil
}

func (r *Random) UpsertNode(_ context.Context, chainId string, role discovery.NodeType, node *lbnode.Node) error {
	r.lock.Lock()
	defer r.lock.Unlock()

	if node.Source() == "native" {
		r.nativeNodes[chainId] = lbnode.UpsertInto(r.nativeNodes[chainId], node)
		return nil
	}

	if role == discovery.NodeTypeArchive {
		r.archiveNodes[chainId] = lbnode.UpsertInto(r.archiveNodes[chainId], node)
	} else {
		r.stateNodes[chainId] = lbnode.UpsertInto(r.stateNodes[chainId], node)
	}
	return nil
}

func (r *Random) RemoveNode(_ context.Context, chainId string, role discovery.NodeType, node *lbnode.Node) error {
	r.lock.Lock()
	defer r.lock.Unlock()

	pool := r.stateNodes
	if node.Source() == "native" {
		pool = r.nativeNodes
	} else if role == discovery.NodeTypeArchive {
		pool = r.archiveNodes
	}
	nodes := pool[chainId]
	for i, existing := range nodes {
		if existing.Key() == node.Key() {
			// Clear the vacated slot so a deleted node cannot pin its
			// client generation through the backing array.
			pool[chainId] = slices.Delete(nodes, i, i+1)
			break
		}
	}
	return nil
}

func (r *Random) UpdateChainHeight(_ context.Context, chainId string, chainHeight *hexutil.Big) error {
	r.lock.Lock()
	defer r.lock.Unlock()

	r.chainHeight[chainId] = chainHeight
	return nil
}

func (r *Random) String() string {
	return "Random"
}

// HasChain distinguishes a discovered but empty pool from an arbitrary ID.
func (r *Random) HasChain(chainId string) bool {
	r.lock.RLock()
	defer r.lock.RUnlock()
	if _, ok := r.stateNodes[chainId]; ok {
		return true
	}
	if _, ok := r.archiveNodes[chainId]; ok {
		return true
	}
	if _, ok := r.nativeNodes[chainId]; ok {
		return true
	}
	_, ok := r.chainHeight[chainId]
	return ok
}

func (r *Random) GetAllNodes(chainId string) ([]*lbnode.Node, bool) {
	r.lock.RLock()
	defer r.lock.RUnlock()

	var nodes []*lbnode.Node
	nodes = append(nodes, r.archiveNodes[chainId]...)
	nodes = append(nodes, r.stateNodes[chainId]...)
	nodes = append(nodes, r.nativeNodes[chainId]...)
	return nodes, len(nodes) > 0
}

func (r *Random) GetArchiveNodes(chainId string) ([]*lbnode.Node, bool) {
	r.lock.RLock()
	defer r.lock.RUnlock()

	nodes, exists := r.archiveNodes[chainId]
	return slices.Clone(nodes), exists
}

func (r *Random) GetStateNodes(chainId string) ([]*lbnode.Node, bool) {
	r.lock.RLock()
	defer r.lock.RUnlock()

	nodes, exists := r.stateNodes[chainId]
	return slices.Clone(nodes), exists
}

func (r *Random) GetNativeNodes(chainId string) ([]*lbnode.Node, bool) {
	r.lock.RLock()
	defer r.lock.RUnlock()

	nodes, exists := r.nativeNodes[chainId]
	return slices.Clone(nodes), exists
}

func (r *Random) GetAllChainsIDs() []string {
	r.lock.RLock()
	defer r.lock.RUnlock()

	chainsMap := make(map[string]bool)
	for chainId := range r.archiveNodes {
		chainsMap[chainId] = true
	}
	for chainId := range r.stateNodes {
		chainsMap[chainId] = true
	}
	for chainId := range r.nativeNodes {
		chainsMap[chainId] = true
	}

	chains := make([]string, 0, len(chainsMap))
	for chainId := range chainsMap {
		chains = append(chains, chainId)
	}
	sort.Strings(chains)
	return chains
}
