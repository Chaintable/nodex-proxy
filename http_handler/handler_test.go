package http_handler

import (
	"bytes"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Chaintable/nodex-proxy/discovery"
	"github.com/Chaintable/nodex-proxy/lb/jsonrpc"
	"github.com/Chaintable/nodex-proxy/types"
	hconfig "github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/cloudwego/hertz/pkg/route"
	"github.com/stretchr/testify/require"
)

// Note: writer etcd keys in writer_handler.go intentionally omit Handler.keyPrefix
// because pipeline/writer/registry.go and pipeline/tracer/pipeline_tracer.go write
// directly under "{chainID}/writers/{nodeID}" and "{chainID}/writers/leader".

type fakeMirrorHandler struct {
	mirrorMap     jsonrpc.MirrorMap
	mirrorLimiter jsonrpc.MirrorLimiter
}

func (f *fakeMirrorHandler) GetMirrorMap() jsonrpc.MirrorMap {
	return f.mirrorMap
}

func (f *fakeMirrorHandler) GetMirrorLimiter() jsonrpc.MirrorLimiter {
	return f.mirrorLimiter
}

func newMirrorTestEngine(mh MirrorHandler) *route.Engine {
	h := NewHandler(nil, nil, nil, "", nil, mh)
	engine := route.NewEngine(hconfig.NewOptions(nil))
	engine.POST("/:chainId/addLocalMirror", h.AddLocalMirror)
	engine.DELETE("/:chainId/deleteLocalMirror", h.DeleteLocalMirror)
	engine.DELETE("/:chainId/deleteAllLocalMirrors", h.DeleteAllLocalMirrors)
	engine.POST("/:chainId/addMirror", h.AddMirror)
	return engine
}

func TestLocalMirrorRateLimitLifecycle(t *testing.T) {
	mh := &fakeMirrorHandler{
		mirrorMap:     jsonrpc.NewMirrorMap(),
		mirrorLimiter: jsonrpc.NewMirrorLimiter(),
	}
	engine := newMirrorTestEngine(mh)

	addMirror := func(chainID string, req AddMirrorRequest) *ut.ResponseRecorder {
		t.Helper()
		payload, err := json.Marshal(req)
		require.NoError(t, err)
		return ut.PerformRequest(
			engine,
			consts.MethodPost,
			"/"+chainID+"/addLocalMirror",
			&ut.Body{Body: bytes.NewReader(payload), Len: len(payload)},
			ut.Header{Key: "Content-Type", Value: "application/json"},
		)
	}

	deleteAllMirrors := func(chainID string) *ut.ResponseRecorder {
		t.Helper()
		return ut.PerformRequest(engine, consts.MethodDelete, "/"+chainID+"/deleteAllLocalMirrors", nil)
	}

	limitOne := 1
	mirrorURL1 := "http://127.0.0.1:18545"
	mirrorURL2 := "http://127.0.0.1:18546"

	// 1. Add mirror with rateLimit = 1: first request allowed, immediate second throttled.
	w := addMirror("1", AddMirrorRequest{Address: "127.0.0.1", Port: 18545, RateLimit: &limitOne})
	require.Equal(t, consts.StatusCreated, w.Code, "body=%s", w.Body.String())
	require.True(t, mh.mirrorLimiter.Allow("1", mirrorURL1))
	require.False(t, mh.mirrorLimiter.Allow("1", mirrorURL1), "second immediate request should be throttled")

	// 2. Negative rateLimit must be rejected with 400 without removing existing throttle.
	negLimit := -1
	w = addMirror("1", AddMirrorRequest{Address: "127.0.0.1", Port: 18545, RateLimit: &negLimit})
	require.Equal(t, consts.StatusBadRequest, w.Code, "body=%s", w.Body.String())
	require.False(t, mh.mirrorLimiter.Allow("1", mirrorURL1), "rejected negative rateLimit must not clear existing throttle")

	// Persistent AddMirror must also reject negative rateLimit before touching etcd.
	negPayload, err := json.Marshal(AddMirrorRequest{Address: "127.0.0.1", Port: 18545, RateLimit: &negLimit})
	require.NoError(t, err)
	w = ut.PerformRequest(
		engine,
		consts.MethodPost,
		"/1/addMirror",
		&ut.Body{Body: bytes.NewReader(negPayload), Len: len(negPayload)},
		ut.Header{Key: "Content-Type", Value: "application/json"},
	)
	require.Equal(t, consts.StatusBadRequest, w.Code, "body=%s", w.Body.String())

	// Direct UpsertMirrorTarget must also reject negative rateLimit without mutating state.
	require.False(t, jsonrpc.UpsertMirrorTarget(mh.mirrorMap, mh.mirrorLimiter, "1", "127.0.0.1:18545", &discovery.MirrorTarget{
		ChainId:   "1",
		AddrKey:   "127.0.0.1:18545",
		Address:   "127.0.0.1",
		Port:      18545,
		RateLimit: &negLimit,
	}))
	require.False(t, mh.mirrorLimiter.Allow("1", mirrorURL1))

	// 3. Update the same mirror with rateLimit = nil: previous limit must be cleared.
	w = addMirror("1", AddMirrorRequest{Address: "127.0.0.1", Port: 18545, RateLimit: nil})
	require.Equal(t, consts.StatusCreated, w.Code, "body=%s", w.Body.String())
	for i := 0; i < 5; i++ {
		require.True(t, mh.mirrorLimiter.Allow("1", mirrorURL1), "mirror should no longer be throttled after clearing rateLimit")
	}

	// 4. Re-add rate-limited mirrors on chain "1", "2", and "1:blue" (colon-prefixed chain ID).
	w = addMirror("1", AddMirrorRequest{Address: "127.0.0.1", Port: 18545, RateLimit: &limitOne})
	require.Equal(t, consts.StatusCreated, w.Code, "body=%s", w.Body.String())
	w = addMirror("1", AddMirrorRequest{Address: "127.0.0.1", Port: 18546, RateLimit: &limitOne})
	require.Equal(t, consts.StatusCreated, w.Code, "body=%s", w.Body.String())
	w = addMirror("2", AddMirrorRequest{Address: "127.0.0.1", Port: 18545, RateLimit: &limitOne})
	require.Equal(t, consts.StatusCreated, w.Code, "body=%s", w.Body.String())
	w = addMirror("1:blue", AddMirrorRequest{Address: "127.0.0.1", Port: 18545, RateLimit: &limitOne})
	require.Equal(t, consts.StatusCreated, w.Code, "body=%s", w.Body.String())

	// Exhaust the 1-token burst on all limiters.
	require.True(t, mh.mirrorLimiter.Allow("1", mirrorURL1))
	require.False(t, mh.mirrorLimiter.Allow("1", mirrorURL1))
	require.True(t, mh.mirrorLimiter.Allow("1", mirrorURL2))
	require.False(t, mh.mirrorLimiter.Allow("1", mirrorURL2))
	require.True(t, mh.mirrorLimiter.Allow("2", mirrorURL1))
	require.False(t, mh.mirrorLimiter.Allow("2", mirrorURL1))
	require.True(t, mh.mirrorLimiter.Allow("1:blue", mirrorURL1))
	require.False(t, mh.mirrorLimiter.Allow("1:blue", mirrorURL1))

	// Deleting all local mirrors for chain "1" must remove chain "1" limits
	// without touching chain "2" or chain "1:blue".
	w = deleteAllMirrors("1")
	require.Equal(t, consts.StatusOK, w.Code, "body=%s", w.Body.String())
	require.Empty(t, mh.mirrorMap.GetMirrorTargets("1"))
	require.True(t, mh.mirrorLimiter.Allow("1", mirrorURL1), "chain 1 limiter should be cleared")
	require.True(t, mh.mirrorLimiter.Allow("1", mirrorURL2), "chain 1 limiter should be cleared")
	require.False(t, mh.mirrorLimiter.Allow("2", mirrorURL1), "chain 2 limiter must remain intact")
	require.False(t, mh.mirrorLimiter.Allow("1:blue", mirrorURL1), "chain 1:blue limiter must not be cleared when deleting chain 1")
}

func TestConcurrentAddAndDeleteAllLocalMirrorsKeepsLimiterConsistent(t *testing.T) {
	mh := &fakeMirrorHandler{
		mirrorMap:     jsonrpc.NewMirrorMap(),
		mirrorLimiter: jsonrpc.NewMirrorLimiter(),
	}
	engine := newMirrorTestEngine(mh)

	limitOne := 1
	payload, err := json.Marshal(AddMirrorRequest{
		Address:   "127.0.0.1",
		Port:      18545,
		RateLimit: &limitOne,
	})
	require.NoError(t, err)
	mirrorURL := "http://127.0.0.1:18545"

	for round := 0; round < 100; round++ {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			w := ut.PerformRequest(
				engine,
				consts.MethodPost,
				"/1/addLocalMirror",
				&ut.Body{Body: bytes.NewReader(payload), Len: len(payload)},
				ut.Header{Key: "Content-Type", Value: "application/json"},
			)
			require.Equal(t, consts.StatusCreated, w.Code)
		}()
		go func() {
			defer wg.Done()
			w := ut.PerformRequest(engine, consts.MethodDelete, "/1/deleteAllLocalMirrors", nil)
			require.Equal(t, consts.StatusOK, w.Code)
		}()
		wg.Wait()

		targets := mh.mirrorMap.GetMirrorTargets("1")
		if len(targets) > 0 {
			first := mh.mirrorLimiter.Allow("1", mirrorURL)
			second := mh.mirrorLimiter.Allow("1", mirrorURL)
			require.False(t, first && second, "round %d: active mirror target lost its rate limiter", round)
		}
	}
}

func TestSelectAllowedMirrorURLsRacingClearChainNeverBypassesExhaustedLimiter(t *testing.T) {
	mirrorMap := jsonrpc.NewMirrorMap()
	mirrorLimiter := jsonrpc.NewMirrorLimiter()
	limitOne := 1
	target := &discovery.MirrorTarget{
		ChainId:   "1",
		AddrKey:   "127.0.0.1:18545",
		Address:   "127.0.0.1",
		Port:      18545,
		RateLimit: &limitOne,
	}

	// Each iteration sets up a rateLimit=1 mirror, exhausts its single burst token,
	// then races SelectAllowedMirrorURLs against ClearChainMirrors. Because both
	// hold MirrorMap's lock, SelectAllowedMirrorURLs either observes the target
	// while its exhausted limiter is still installed (denied) or observes no
	// target after ClearChainMirrors (empty) — never a second allowed call.
	for round := 0; round < 200; round++ {
		require.True(t, jsonrpc.UpsertMirrorTarget(mirrorMap, mirrorLimiter, "1", target.AddrKey, target))
		require.Len(t, jsonrpc.SelectAllowedMirrorURLs(mirrorMap, mirrorLimiter, "1"), 1)

		var leaked atomic.Int32
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if urls := jsonrpc.SelectAllowedMirrorURLs(mirrorMap, mirrorLimiter, "1"); len(urls) > 0 {
				leaked.Add(1)
			}
		}()
		go func() {
			defer wg.Done()
			jsonrpc.ClearChainMirrors(mirrorMap, mirrorLimiter, "1")
		}()
		wg.Wait()

		require.Zero(t, leaked.Load(), "round %d: exhausted limiter allowed a request during ClearChainMirrors", round)
	}
}

// minimalMirrorMap and minimalMirrorLimiter implement only the original
// 6-method MirrorMap and 3-method MirrorLimiter interfaces to verify
// backwards compatibility for external callers.
type minimalMirrorMap struct {
	cachedURLs []string
}

func (minimalMirrorMap) AddMirrorTarget(string, string, *discovery.MirrorTarget) {}
func (minimalMirrorMap) DeleteMirrorTarget(string, string)                       {}
func (minimalMirrorMap) GetMirrorTargets(string) []*discovery.MirrorTarget       { return nil }
func (m minimalMirrorMap) GetMirrorURLs(string) []string                         { return m.cachedURLs }
func (minimalMirrorMap) GetAllMirrors() map[string][]*discovery.MirrorTarget     { return nil }
func (minimalMirrorMap) DeleteChainMirrors(string)                               {}

type minimalMirrorLimiter struct{}

func (minimalMirrorLimiter) Allow(string, string) bool            { return true }
func (minimalMirrorLimiter) UpdateLimit(string, string, int) bool { return true }
func (minimalMirrorLimiter) RemoveLimit(string, string)           {}

func TestMinimalMirrorInterfacesCompatibleWithPreProcessors(t *testing.T) {
	cfg := types.DefaultConfig()
	cfg.Processor.RequestMirror.Enable = true
	var mm jsonrpc.MirrorMap = minimalMirrorMap{}
	var ml jsonrpc.MirrorLimiter = minimalMirrorLimiter{}

	procs := jsonrpc.GetPreProcessorHertz(&cfg, jsonrpc.NewHeightMap(), mm, ml)
	require.NotEmpty(t, procs)
	require.Nil(t, jsonrpc.SelectAllowedMirrorURLs(mm, ml, "1"))
	jsonrpc.ClearChainMirrors(mm, ml, "1")

	// Fallback SelectAllowedMirrorURLs must not overwrite a custom MirrorMap's
	// cached URL slice when filtering out throttled URLs.
	cached := []string{"http://mirror-a:8545", "http://mirror-b:8545"}
	customMap := minimalMirrorMap{cachedURLs: cached}
	realLimiter := jsonrpc.NewMirrorLimiter()
	realLimiter.UpdateLimit("1", cached[0], 1)
	require.True(t, realLimiter.Allow("1", cached[0]))
	require.False(t, realLimiter.Allow("1", cached[0]))

	allowed := jsonrpc.SelectAllowedMirrorURLs(customMap, realLimiter, "1")
	require.Equal(t, []string{"http://mirror-b:8545"}, allowed)
	require.Equal(t, []string{"http://mirror-a:8545", "http://mirror-b:8545"}, cached, "custom MirrorMap backing slice must not be mutated")
}
