package jsonrpc

import (
	"sync"

	"golang.org/x/time/rate"
)

type MirrorLimiter interface {
	Allow(chainId, mirrorURL string) bool
	UpdateLimit(chainId, mirrorURL string, rps int) bool
	RemoveLimit(chainId, mirrorURL string)
}

// ChainMirrorLimiter is an optional extension of MirrorLimiter that supports
// removing every rate limiter registered for a chain in one operation.
type ChainMirrorLimiter interface {
	MirrorLimiter
	RemoveChainLimits(chainId string)
}

type mirrorLimiter struct {
	limiters map[string]map[string]*rate.Limiter
	sync.RWMutex
}

func NewMirrorLimiter() MirrorLimiter {
	return &mirrorLimiter{
		limiters: make(map[string]map[string]*rate.Limiter),
	}
}

func (ml *mirrorLimiter) UpdateLimit(chainId, mirrorURL string, rps int) bool {
	if chainId == "" || mirrorURL == "" || rps < 0 {
		return false
	}

	ml.Lock()
	defer ml.Unlock()

	if rps == 0 {
		if chainLimiters := ml.limiters[chainId]; chainLimiters != nil {
			delete(chainLimiters, mirrorURL)
			if len(chainLimiters) == 0 {
				delete(ml.limiters, chainId)
			}
		}
		return true
	}

	chainLimiters := ml.limiters[chainId]
	if chainLimiters == nil {
		chainLimiters = make(map[string]*rate.Limiter)
		ml.limiters[chainId] = chainLimiters
	}
	chainLimiters[mirrorURL] = rate.NewLimiter(rate.Limit(rps), rps)
	return true
}

func (ml *mirrorLimiter) RemoveLimit(chainId, mirrorURL string) {
	ml.Lock()
	if chainLimiters := ml.limiters[chainId]; chainLimiters != nil {
		delete(chainLimiters, mirrorURL)
		if len(chainLimiters) == 0 {
			delete(ml.limiters, chainId)
		}
	}
	ml.Unlock()
}

func (ml *mirrorLimiter) RemoveChainLimits(chainId string) {
	ml.Lock()
	delete(ml.limiters, chainId)
	ml.Unlock()
}

func (ml *mirrorLimiter) Allow(chainId, mirrorURL string) bool {
	ml.RLock()
	var limiter *rate.Limiter
	if chainLimiters := ml.limiters[chainId]; chainLimiters != nil {
		limiter = chainLimiters[mirrorURL]
	}
	ml.RUnlock()

	if limiter == nil {
		return true
	}
	return limiter.Allow()
}
