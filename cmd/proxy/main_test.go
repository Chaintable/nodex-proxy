package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Chaintable/nodex-proxy/http_handler"
	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/Chaintable/nodex-proxy/usage"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	hconfig "github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/cloudwego/hertz/pkg/route"
	"github.com/cloudwego/hertz/pkg/route/param"
	"github.com/stretchr/testify/require"
)

func init() {
	log.InitLogger("error")
}

type fakeRPCRequestHandler struct {
	chainID string
}

func (h *fakeRPCRequestHandler) ServeHTTP(_ context.Context, _ *app.RequestContext, chainID string) {
	h.chainID = chainID
	time.Sleep(2 * time.Millisecond)
}

type capturingUsageProducer struct {
	mu      sync.Mutex
	records []usage.Record
}

func (p *capturingUsageProducer) Write(_ context.Context, records []usage.Record) error {
	p.mu.Lock()
	p.records = append(p.records, records...)
	p.mu.Unlock()
	return nil
}

func (p *capturingUsageProducer) Close() error { return nil }

func (p *capturingUsageProducer) snapshot() []usage.Record {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]usage.Record(nil), p.records...)
}

func TestRPCRequestHandlerCollectsHeaderAndDuration(t *testing.T) {
	tests := []struct {
		name        string
		clientID    string
		expectedID  string
		pathChainID string
	}{
		{
			name:        "missing client id",
			expectedID:  usage.UnknownClientID,
			pathChainID: "0x1-version-id",
		},
		{
			name:        "provided client id",
			clientID:    "instance:123",
			expectedID:  "instance:123",
			pathChainID: "56",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			producer := &capturingUsageProducer{}
			collector := usage.NewCollector(producer, time.Hour)
			rpcHandler := &fakeRPCRequestHandler{}
			handler := newRPCRequestHandler(rpcHandler, collector)
			requestContext := app.NewContext(1)
			requestContext.Params = param.Params{{Key: "chainId", Value: tt.pathChainID}}
			if tt.clientID != "" {
				requestContext.Request.Header.Set("client-id", tt.clientID)
			}

			handler(context.Background(), requestContext)
			require.NoError(t, collector.Close(context.Background()))

			records := producer.snapshot()
			require.Equal(t, tt.pathChainID, rpcHandler.chainID)
			require.Len(t, records, 1)
			require.Equal(t, tt.expectedID, records[0].ClientID)
			require.Equal(t, usage.ServiceLeafage, records[0].Service)
			require.Equal(t, usage.ResourceTypeRead, records[0].ResourceType)
			require.GreaterOrEqual(t, records[0].Usage, int64(2))
		})
	}
}

func TestRPCRequestHandlerDisabled(t *testing.T) {
	rpcHandler := &fakeRPCRequestHandler{}
	handler := newRPCRequestHandler(rpcHandler, nil)
	requestContext := app.NewContext(1)
	requestContext.Params = param.Params{{Key: "chainId", Value: "1"}}

	handler(context.Background(), requestContext)
	require.Equal(t, "1", rpcHandler.chainID)
}

func TestRPCRequestHandlerSkipsUsageForInvalidChain(t *testing.T) {
	producer := &capturingUsageProducer{}
	collector := usage.NewCollector(producer, time.Hour)
	rpcHandler := &fakeRPCRequestHandler{}
	handler := newRPCRequestHandler(rpcHandler, collector)
	requestContext := app.NewContext(1)
	requestContext.Params = param.Params{{Key: "chainId", Value: "not-a-chain"}}

	handler(context.Background(), requestContext)
	require.NoError(t, collector.Close(context.Background()))

	require.Equal(t, "not-a-chain", rpcHandler.chainID)
	require.Empty(t, producer.snapshot())
}

func TestGracefulExitWaitCoversAllUpstreamAttempts(t *testing.T) {
	cfg := &types.Config{
		DefaultRPCTimeout:      5000,
		RPCMethodTimeoutConfig: map[string]int{"eth_call": 12000},
		ConnDialTimeout:        3000,
		ConnMaxWaitTimeout:     1000,
	}
	require.Equal(t, 53*time.Second, gracefulExitWait(cfg))
}

func TestGracefulExitWaitSaturatesOnOverflow(t *testing.T) {
	cfg := &types.Config{DefaultRPCTimeout: int(^uint(0) >> 1)}
	require.Equal(t, maxExitWait, gracefulExitWait(cfg))
}

const testExitWait = 5 * time.Second

func newTestAdminHandler() *http_handler.Handler {
	return http_handler.NewHandler(nil, nil, nil, "", nil, nil)
}

func TestRPCListenerServesOnlyReadinessAndRPC(t *testing.T) {
	engine := route.NewEngine(hconfig.NewOptions(nil))
	rpcHandler := &fakeRPCRequestHandler{}
	registerRPCRoutes(engine, newRPCRequestHandler(rpcHandler, nil))

	for _, r := range engine.Routes() {
		require.Contains(t, []string{"/status", "/:chainId"}, r.Path,
			"%s %s must not be served on the client-facing listener", r.Method, r.Path)
	}

	require.Equal(t, http.StatusOK, ut.PerformRequest(engine, http.MethodGet, "/status", nil).Code)

	for _, req := range []struct{ method, path string }{
		{http.MethodPost, "/1/addNode"},
		{http.MethodPut, "/1/updateNode/node-a"},
		{http.MethodPost, "/1/writers/switchLeader"},
		{http.MethodPost, "/1/addMirror"},
		{http.MethodGet, "/debug/pprof/"},
		{http.MethodGet, "/debug/pprof/cmdline"},
	} {
		w := ut.PerformRequest(engine, req.method, req.path, nil)
		require.Equal(t, http.StatusNotFound, w.Code, "%s %s", req.method, req.path)
	}
	require.Empty(t, rpcHandler.chainID, "management paths must not reach the RPC handler")

	// Single-segment management paths are just chain ids on this listener.
	ut.PerformRequest(engine, http.MethodGet, "/getChains", nil)
	require.Equal(t, "getChains", rpcHandler.chainID)
}

func TestAdminListenerServesManagementAndPprof(t *testing.T) {
	engine := route.NewEngine(hconfig.NewOptions(nil))
	registerAdminRoutes(engine, newTestAdminHandler())

	routes := map[string]bool{}
	for _, r := range engine.Routes() {
		require.NotEqual(t, "/:chainId", r.Path, "JSON-RPC must not be served on the admin listener")
		routes[r.Method+" "+r.Path] = true
	}
	for _, want := range []string{
		"GET /getChains",
		"POST /:chainId/addNode",
		"PUT /:chainId/updateNode/:nodeKey",
		"POST /:chainId/addLocalNode",
		"POST /:chainId/writers/switchLeader",
		"POST /:chainId/addMirror",
		"POST /:chainId/addLocalMirror",
		"GET /getAllMirrors",
		"GET /debug/pprof/*path",
	} {
		require.True(t, routes[want], "admin listener is missing %s", want)
	}
}

func TestMetricsListenerServesOnlyMetrics(t *testing.T) {
	mux := newMetricsMux()
	for path, want := range map[string]int{
		"/metrics":             http.StatusOK,
		"/debug/pprof/":        http.StatusNotFound,
		"/debug/pprof/cmdline": http.StatusNotFound,
	} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, want, rec.Code, path)
	}
}

// The pprof adaptor writes straight to the connection, so it is exercised on a
// real listener rather than through ut.PerformRequest.
func TestAdminServerServesPprofOnGivenListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := newAdminServer(ln, newTestAdminHandler(), testExitWait)
	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run() }()
	t.Cleanup(func() {
		require.NoError(t, srv.Shutdown(context.Background()))
		select {
		case err := <-runErr:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("admin server did not stop after Shutdown")
		}
	})

	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	base := "http://" + ln.Addr().String()
	get := func(path string) (int, string, error) {
		resp, err := client.Get(base + path)
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body), err
	}
	require.Eventually(t, func() bool {
		code, _, err := get("/debug/pprof/cmdline")
		return err == nil && code == http.StatusOK
	}, 5*time.Second, 20*time.Millisecond)

	t.Run("index and named profiles", func(t *testing.T) {
		for path, want := range map[string]string{
			"/debug/pprof/":                  "Types of profiles available",
			"/debug/pprof/goroutine?debug=1": "goroutine profile",
		} {
			code, body, err := get(path)
			require.NoError(t, err, path)
			require.Equal(t, http.StatusOK, code, path)
			require.Contains(t, body, want, path)
		}
	})

	t.Run("trace streams while it is collected", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel() // disconnecting also stops the trace on the server
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/debug/pprof/trace?seconds=10", nil)
		require.NoError(t, err)
		start := time.Now()
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		_, err = io.ReadFull(resp.Body, make([]byte, 1))
		require.NoError(t, err)
		require.Less(t, time.Since(start), 5*time.Second, "trace data must arrive before collection ends")
	})

	t.Run("client disconnect stops a CPU profile", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/debug/pprof/profile?seconds=30", nil)
		require.NoError(t, err)
		_, err = client.Do(req)
		require.Error(t, err)

		// If the disconnect did not reach the handler, the abandoned profile
		// would hold the CPU profiler for 30s and every new one would get 500.
		require.Eventually(t, func() bool {
			code, _, err := get("/debug/pprof/profile?seconds=1")
			return err == nil && code == http.StatusOK
		}, 8*time.Second, 100*time.Millisecond)
	})
}

func TestListensOnLoopbackOnly(t *testing.T) {
	// Judged by the bound address: "localhost" counts because it resolved to
	// loopback, and an unspecified address does not.
	for addr, want := range map[string]bool{
		"127.0.0.1:0": true,
		"localhost:0": true,
		"0.0.0.0:0":   false,
	} {
		ln, err := net.Listen("tcp", addr)
		require.NoError(t, err, addr)
		require.Equal(t, want, listensOnLoopbackOnly(ln), addr)
		require.NoError(t, ln.Close())
	}
}

// waitServing blocks until something answers HTTP on addr. The listener is
// bound before Run, so the kernel completes TCP handshakes before hertz serves
// and a successful dial alone does not mean a Shutdown would take effect.
func waitServing(t *testing.T, addr string) {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
	require.Eventually(t, func() bool {
		resp, err := client.Get("http://" + addr + "/")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return true
	}, 5*time.Second, 20*time.Millisecond)
}

func TestAdminShutdownNotHeldByIdleKeepAliveClient(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := newAdminServer(ln, newTestAdminHandler(), 30*time.Second)
	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run() }()
	waitServing(t, ln.Addr().String())

	// A client that would keep its connection idle after the response.
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	resp, err := (&http.Client{Transport: transport}).Get("http://" + ln.Addr().String() + "/debug/pprof/cmdline")
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	start := time.Now()
	require.NoError(t, srv.Shutdown(context.Background()))
	require.NoError(t, <-runErr)
	require.Less(t, time.Since(start), 10*time.Second, "an idle client must not hold the 30s drain budget")
}

func TestAdminDrainsAlongsideRPC(t *testing.T) {
	start := func(srv *server.Hertz, ln net.Listener) <-chan error {
		stopped := make(chan error, 1)
		go func() { stopped <- srv.Run() }()
		waitServing(t, ln.Addr().String())
		return stopped
	}

	rpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	rpc := server.Default(server.WithListener(rpcLn))
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	admin := newAdminServer(adminLn, newTestAdminHandler(), testExitWait)
	wait := drainAlongside(rpc, admin)
	rpcStopped, adminStopped := start(rpc, rpcLn), start(admin, adminLn)

	// Shutting down RPC (what Spin does on SIGTERM) also drains admin,
	// without anyone calling wait.
	require.NoError(t, rpc.Shutdown(context.Background()))
	for name, stopped := range map[string]<-chan error{"rpc": rpcStopped, "admin": adminStopped} {
		select {
		case err := <-stopped:
			require.NoError(t, err, name)
		case <-time.After(10 * time.Second):
			t.Fatalf("%s server did not stop", name)
		}
	}
	wait()
}

func TestAdminDrainWaitShutsDownWhenRPCNeverDid(t *testing.T) {
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	admin := newAdminServer(adminLn, newTestAdminHandler(), testExitWait)
	wait := drainAlongside(server.Default(), admin)
	stopped := make(chan error, 1)
	go func() { stopped <- admin.Run() }()
	waitServing(t, adminLn.Addr().String())

	wait()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("admin server did not stop")
	}
}

func TestRPCAndTLSServersCapMaxKeepBodySize(t *testing.T) {
	require.Equal(t, 64<<10, rpcMaxKeepBodySize)

	rpcSrv := newRPCServer("127.0.0.1:0", testExitWait)
	require.Equal(t, rpcMaxKeepBodySize, rpcSrv.GetOptions().MaxKeepBodySize)

	dir := t.TempDir()
	writeTestCert(t, dir, 1)
	certs, err := newCertReloader(t.Context(), filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"), time.Hour)
	require.NoError(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	tlsSrv := newTLSServer(ln, certs, func(_ context.Context, _ *app.RequestContext) {}, testExitWait)
	require.Equal(t, rpcMaxKeepBodySize, tlsSrv.GetOptions().MaxKeepBodySize)

	oversized := make([]byte, 256<<10)
	for i := range oversized {
		oversized[i] = 'a'
	}

	for name, srv := range map[string]*server.Hertz{
		"rpc": rpcSrv,
		"tls": tlsSrv,
	} {
		t.Run(name, func(t *testing.T) {
			c := srv.NewContext()
			c.Response.SetMaxKeepBodySize(srv.GetOptions().MaxKeepBodySize)

			// Bodies larger than MaxKeepBodySize release their backing slice on Reset.
			c.Response.SetBody(oversized)
			require.GreaterOrEqual(t, cap(c.Response.BodyBytes()), len(oversized))
			c.Response.Reset()
			require.Empty(t, c.Response.BodyBytes())
			require.Zero(t, cap(c.Response.BodyBytes()),
				"resetting an oversized response must release backing slice capacity > MaxKeepBodySize")
		})
	}
}
