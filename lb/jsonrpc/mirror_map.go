package jsonrpc

import (
	"sync"

	"github.com/Chaintable/nodex-proxy/discovery"
)

type MirrorMap interface {
	AddMirrorTarget(chainId string, addrKey string, target *discovery.MirrorTarget)
	DeleteMirrorTarget(chainId string, addrKey string)
	GetMirrorTargets(chainId string) []*discovery.MirrorTarget
	GetMirrorURLs(chainId string) []string
	GetAllMirrors() map[string][]*discovery.MirrorTarget
	DeleteChainMirrors(chainId string)
}

// CoordinatedMirrorMap is an optional extension of MirrorMap that serializes
// mirror map and rate limiter mutations/selection under the mirror map lock
// (lock order: MirrorMap -> MirrorLimiter).
type CoordinatedMirrorMap interface {
	MirrorMap
	UpsertMirrorTarget(chainId, addrKey string, target *discovery.MirrorTarget, limiter MirrorLimiter) bool
	RemoveMirrorTarget(chainId, addrKey, mirrorURL string, limiter MirrorLimiter)
	ClearChainMirrors(chainId string, limiter MirrorLimiter)
	SelectAllowedMirrorURLs(chainId string, limiter MirrorLimiter) []string
}

type mirrorMap struct {
	mirrors map[string]map[string]*discovery.MirrorTarget
	sync.RWMutex
}

func NewMirrorMap() MirrorMap {
	return &mirrorMap{
		mirrors: make(map[string]map[string]*discovery.MirrorTarget),
	}
}

func (m *mirrorMap) AddMirrorTarget(chainId string, addrKey string, target *discovery.MirrorTarget) {
	m.Lock()
	defer m.Unlock()

	if m.mirrors[chainId] == nil {
		m.mirrors[chainId] = make(map[string]*discovery.MirrorTarget)
	}

	m.mirrors[chainId][addrKey] = target
}

func (m *mirrorMap) DeleteMirrorTarget(chainId string, addrKey string) {
	m.Lock()
	defer m.Unlock()

	if m.mirrors[chainId] != nil {
		delete(m.mirrors[chainId], addrKey)

		if len(m.mirrors[chainId]) == 0 {
			delete(m.mirrors, chainId)
		}
	}
}

func (m *mirrorMap) GetMirrorTargets(chainId string) []*discovery.MirrorTarget {
	m.RLock()
	defer m.RUnlock()

	targets := []*discovery.MirrorTarget{}
	if m.mirrors[chainId] != nil {
		for _, target := range m.mirrors[chainId] {
			targets = append(targets, target)
		}
	}

	return targets
}

func (m *mirrorMap) GetMirrorURLs(chainId string) []string {
	m.RLock()
	defer m.RUnlock()

	urls := []string{}
	if m.mirrors[chainId] != nil {
		for _, target := range m.mirrors[chainId] {
			urls = append(urls, target.URL())
		}
	}

	return urls
}

func (m *mirrorMap) DeleteChainMirrors(chainId string) {
	m.Lock()
	defer m.Unlock()

	delete(m.mirrors, chainId)
}

func (m *mirrorMap) HasChain(chainId string) bool {
	m.RLock()
	defer m.RUnlock()

	return len(m.mirrors[chainId]) > 0
}

func (m *mirrorMap) chainHasURLUnlocked(chainId, url string) bool {
	if url == "" {
		return false
	}
	for _, t := range m.mirrors[chainId] {
		if t != nil && t.Address != "" && t.Port > 0 && t.URL() == url {
			return true
		}
	}
	return false
}

func (m *mirrorMap) UpsertMirrorTarget(chainId, addrKey string, target *discovery.MirrorTarget, limiter MirrorLimiter) bool {
	if target == nil || (target.RateLimit != nil && *target.RateLimit < 0) {
		return false
	}

	m.Lock()
	defer m.Unlock()

	oldURL := ""
	if m.mirrors[chainId] != nil {
		if existing := m.mirrors[chainId][addrKey]; existing != nil && existing.Address != "" && existing.Port > 0 {
			oldURL = existing.URL()
		}
	} else {
		m.mirrors[chainId] = make(map[string]*discovery.MirrorTarget)
	}
	m.mirrors[chainId][addrKey] = target

	if limiter == nil {
		return true
	}
	newURL := target.URL()
	if oldURL != "" && oldURL != newURL && !m.chainHasURLUnlocked(chainId, oldURL) {
		limiter.RemoveLimit(chainId, oldURL)
	}
	if target.RateLimit != nil && *target.RateLimit > 0 {
		limiter.UpdateLimit(chainId, newURL, *target.RateLimit)
	} else {
		limiter.RemoveLimit(chainId, newURL)
	}
	return true
}

func (m *mirrorMap) RemoveMirrorTarget(chainId, addrKey, mirrorURL string, limiter MirrorLimiter) {
	m.Lock()
	defer m.Unlock()

	existingURL := ""
	if m.mirrors[chainId] != nil {
		if existing := m.mirrors[chainId][addrKey]; existing != nil && existing.Address != "" && existing.Port > 0 {
			existingURL = existing.URL()
		}
		delete(m.mirrors[chainId], addrKey)
		if len(m.mirrors[chainId]) == 0 {
			delete(m.mirrors, chainId)
		}
	}

	if limiter != nil {
		if existingURL != "" && !m.chainHasURLUnlocked(chainId, existingURL) {
			limiter.RemoveLimit(chainId, existingURL)
		}
		if mirrorURL != "" && mirrorURL != existingURL && !m.chainHasURLUnlocked(chainId, mirrorURL) {
			limiter.RemoveLimit(chainId, mirrorURL)
		}
	}
}

func (m *mirrorMap) ClearChainMirrors(chainId string, limiter MirrorLimiter) {
	m.Lock()
	defer m.Unlock()

	var urls []string
	if limiter != nil {
		if _, ok := limiter.(ChainMirrorLimiter); !ok && m.mirrors[chainId] != nil {
			urls = make([]string, 0, len(m.mirrors[chainId]))
			for _, target := range m.mirrors[chainId] {
				urls = append(urls, target.URL())
			}
		}
	}
	delete(m.mirrors, chainId)

	if limiter == nil {
		return
	}
	if cl, ok := limiter.(ChainMirrorLimiter); ok {
		cl.RemoveChainLimits(chainId)
		return
	}
	for _, u := range urls {
		limiter.RemoveLimit(chainId, u)
	}
}

func (m *mirrorMap) SelectAllowedMirrorURLs(chainId string, limiter MirrorLimiter) []string {
	m.RLock()
	defer m.RUnlock()

	targets := m.mirrors[chainId]
	if len(targets) == 0 {
		return nil
	}
	urls := make([]string, 0, len(targets))
	for _, target := range targets {
		u := target.URL()
		if limiter == nil || limiter.Allow(chainId, u) {
			urls = append(urls, u)
		}
	}
	return urls
}

func (m *mirrorMap) GetAllMirrors() map[string][]*discovery.MirrorTarget {
	m.RLock()
	defer m.RUnlock()

	result := make(map[string][]*discovery.MirrorTarget)
	for chainId, targetMap := range m.mirrors {
		if len(targetMap) > 0 {
			targets := make([]*discovery.MirrorTarget, 0, len(targetMap))
			for _, target := range targetMap {
				targets = append(targets, target)
			}
			result[chainId] = targets
		}
	}

	return result
}

// UpsertMirrorTarget atomically updates m and limiter when m implements
// CoordinatedMirrorMap, falling back to separate calls for custom MirrorMap
// implementations. Negative rate limits are rejected without mutating state.
func UpsertMirrorTarget(m MirrorMap, limiter MirrorLimiter, chainId, addrKey string, target *discovery.MirrorTarget) bool {
	if m == nil || target == nil || (target.RateLimit != nil && *target.RateLimit < 0) {
		return false
	}
	if cm, ok := m.(CoordinatedMirrorMap); ok {
		return cm.UpsertMirrorTarget(chainId, addrKey, target, limiter)
	}
	m.AddMirrorTarget(chainId, addrKey, target)
	if limiter != nil {
		if target.RateLimit != nil && *target.RateLimit > 0 {
			limiter.UpdateLimit(chainId, target.URL(), *target.RateLimit)
		} else {
			limiter.RemoveLimit(chainId, target.URL())
		}
	}
	return true
}

// RemoveMirrorTarget deletes a mirror target and its rate limiter, serialized
// when m implements CoordinatedMirrorMap.
func RemoveMirrorTarget(m MirrorMap, limiter MirrorLimiter, chainId, addrKey, mirrorURL string) {
	if m == nil {
		return
	}
	if cm, ok := m.(CoordinatedMirrorMap); ok {
		cm.RemoveMirrorTarget(chainId, addrKey, mirrorURL, limiter)
		return
	}
	if mirrorURL == "" {
		for _, t := range m.GetMirrorTargets(chainId) {
			if t.AddrKey == addrKey {
				mirrorURL = t.URL()
				break
			}
		}
	}
	m.DeleteMirrorTarget(chainId, addrKey)
	if limiter != nil && mirrorURL != "" {
		limiter.RemoveLimit(chainId, mirrorURL)
	}
}

// ClearChainMirrors removes all mirror targets and rate limiters for chainId,
// serialized when m implements CoordinatedMirrorMap.
func ClearChainMirrors(m MirrorMap, limiter MirrorLimiter, chainId string) {
	if m == nil {
		return
	}
	if cm, ok := m.(CoordinatedMirrorMap); ok {
		cm.ClearChainMirrors(chainId, limiter)
		return
	}
	var urls []string
	if limiter != nil {
		if _, ok := limiter.(ChainMirrorLimiter); !ok {
			urls = m.GetMirrorURLs(chainId)
		}
	}
	m.DeleteChainMirrors(chainId)
	if limiter == nil {
		return
	}
	if cl, ok := limiter.(ChainMirrorLimiter); ok {
		cl.RemoveChainLimits(chainId)
		return
	}
	for _, u := range urls {
		limiter.RemoveLimit(chainId, u)
	}
}

// SelectAllowedMirrorURLs returns the mirror URLs for chainId that pass
// limiter.Allow, serialized against concurrent clears when m implements
// CoordinatedMirrorMap.
func SelectAllowedMirrorURLs(m MirrorMap, limiter MirrorLimiter, chainId string) []string {
	if m == nil {
		return nil
	}
	if cm, ok := m.(CoordinatedMirrorMap); ok {
		return cm.SelectAllowedMirrorURLs(chainId, limiter)
	}
	urls := m.GetMirrorURLs(chainId)
	if len(urls) == 0 || limiter == nil {
		return urls
	}
	allowed := make([]string, 0, len(urls))
	for _, u := range urls {
		if limiter.Allow(chainId, u) {
			allowed = append(allowed, u)
		}
	}
	return allowed
}
