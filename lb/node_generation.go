package lb

import (
	"context"
	"sync"

	"github.com/Chaintable/nodex-proxy/discovery"
)

// nodeIdentity identifies a node within its selector pool. Regular
// (state/archive) nodes and native nodes are separate namespaces both in
// etcd (<chain>/nodes/<key> vs <chain>/nativeNodes/<key>) and in the
// selector pools, so a same-named native node must not invalidate a regular
// node's in-flight health check or vice versa.
type nodeIdentity struct {
	chainId string
	nodeKey string
	native  bool
}

type genCancel struct {
	gen     uint64
	ctx     context.Context
	cancel  context.CancelFunc
	hasSpec bool
	spec    discovery.TargetNode
	recheck bool
}

// nodeGenerations invalidates in-flight health checks that raced with newer
// discovery events. A PUT bumps the node's generation before starting its
// health check; the check re-validates the generation before publishing, so
// a stale result can never resurrect a removed node or overwrite newer
// state. Generations are drawn from one monotonically increasing sequence,
// so Forget and DiscardIfCurrent can delete entries outright: a later PUT
// gets a strictly larger generation and an old check can never match again
// (no ABA), keeping the maps bounded by the number of live nodes.
type nodeGenerations struct {
	mu      sync.Mutex
	seq     uint64
	gens    map[nodeIdentity]uint64
	cancels map[nodeIdentity]genCancel
}

func newNodeGenerations() *nodeGenerations {
	return &nodeGenerations{
		gens:    make(map[nodeIdentity]uint64),
		cancels: make(map[nodeIdentity]genCancel),
	}
}

// Bump registers a new generation for the node, invalidating and canceling all
// in-flight health checks for it, and returns the generation to be captured by
// the check started for this event.
func (n *nodeGenerations) Bump(id nodeIdentity) uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	if prev, ok := n.cancels[id]; ok {
		prev.cancel()
		delete(n.cancels, id)
	}
	n.seq++
	n.gens[id] = n.seq
	return n.seq
}

// BumpWithContext bumps the node's generation, cancels any previous in-flight
// health-check context for id, and creates a derived cancellable context bound
// to this generation. The returned cleanup func cancels the context and drops
// the cancel map entry if it still belongs to this generation.
func (n *nodeGenerations) BumpWithContext(parent context.Context, id nodeIdentity) (uint64, context.Context, func()) {
	gen, ctx, cleanup, _ := n.BumpOrCoalesceWithContext(parent, id, nil)
	return gen, ctx, cleanup
}

// BumpOrCoalesceWithContext behaves like BumpWithContext, except when an
// in-flight health check already exists for id with an identical TargetNode
// specification, it coalesces the duplicate discovery PUT (returning
// coalesced=true) so periodic identical PUTs cannot starve a queued probe.
func (n *nodeGenerations) BumpOrCoalesceWithContext(parent context.Context, id nodeIdentity, spec *discovery.TargetNode) (uint64, context.Context, func(), bool) {
	if parent == nil {
		parent = context.Background()
	}
	n.mu.Lock()
	if prev, ok := n.cancels[id]; ok {
		if spec != nil && prev.hasSpec && prev.spec == *spec && prev.ctx != nil && prev.ctx.Err() == nil {
			prev.recheck = true
			n.cancels[id] = prev
			gen := prev.gen
			n.mu.Unlock()
			return gen, nil, nil, true
		}
		prev.cancel()
	}
	n.seq++
	gen := n.seq
	n.gens[id] = gen
	ctx, cancel := context.WithCancel(parent)
	entry := genCancel{gen: gen, ctx: ctx, cancel: cancel}
	if spec != nil {
		entry.hasSpec = true
		entry.spec = *spec
	}
	n.cancels[id] = entry
	n.mu.Unlock()

	cleanup := func() {
		cancel()
		n.mu.Lock()
		if cur, ok := n.cancels[id]; ok && cur.gen == gen {
			delete(n.cancels, id)
		}
		n.mu.Unlock()
	}
	return gen, ctx, cleanup, false
}

// Forget drops the node's entry, canceling and invalidating all in-flight
// health checks for it: generations start at 1, so a missing entry can never
// match.
func (n *nodeGenerations) Forget(id nodeIdentity) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if prev, ok := n.cancels[id]; ok {
		prev.cancel()
		delete(n.cancels, id)
	}
	delete(n.gens, id)
}

// DiscardOrRetryIfCurrent either schedules one more probe pass (when an
// identical discovery PUT was coalesced into gen while the failed attempt ran
// and the context is still live) or drops id's generation/cancel entries.
func (n *nodeGenerations) DiscardOrRetryIfCurrent(id nodeIdentity, gen uint64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.gens[id] != gen {
		return false
	}
	if cur, ok := n.cancels[id]; ok && cur.gen == gen {
		if cur.recheck && cur.ctx != nil && cur.ctx.Err() == nil {
			cur.recheck = false
			n.cancels[id] = cur
			return true
		}
		cur.cancel()
		delete(n.cancels, id)
	}
	delete(n.gens, id)
	return false
}

// DiscardIfCurrent drops the node's generation and cancel entries only if gen
// is still the latest generation for id. Used when a probe for an unpooled
// node fails or is canceled so failed distinct keys do not accumulate in maps.
func (n *nodeGenerations) DiscardIfCurrent(id nodeIdentity, gen uint64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.gens[id] != gen {
		return false
	}
	if cur, ok := n.cancels[id]; ok && cur.gen == gen {
		cur.cancel()
		delete(n.cancels, id)
	}
	delete(n.gens, id)
	return true
}

// ApplyIfCurrent runs apply only if gen is still the node's latest
// generation, holding the lock so no Bump/Forget can interleave with apply.
func (n *nodeGenerations) ApplyIfCurrent(id nodeIdentity, gen uint64, apply func()) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.gens[id] != gen {
		return false
	}
	if cur, ok := n.cancels[id]; ok && cur.gen == gen {
		delete(n.cancels, id)
	}
	apply()
	return true
}

// HasChain reports whether any node for chainID has a live generation entry
// (for example, while its initial health check is still running).
func (n *nodeGenerations) HasChain(chainID string) bool {
	if n == nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for id := range n.gens {
		if id.chainId == chainID {
			return true
		}
	}
	return false
}
