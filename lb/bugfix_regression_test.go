package lb

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Chaintable/nodex-proxy/discovery"
	ejrpc "github.com/Chaintable/nodex-proxy/jsonrpc"
	jrpc "github.com/Chaintable/nodex-proxy/lb/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lb/lbnode"
	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	hconfig "github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/cloudwego/hertz/pkg/route"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestEmptyBatchAndInvalidRequests(t *testing.T) {
	log.InitLogger("error")
	lbi := newBenchLoadBalancer(t, []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`))

	engine := route.NewEngine(hconfig.NewOptions(nil))
	engine.Any("/:chainId", func(ctx context.Context, c *app.RequestContext) {
		lbi.ServeHTTP(ctx, c, c.Param("chainId"))
	})

	singleCases := []struct {
		name     string
		body     string
		wantCode ejrpc.ErrorCode
		wantID   string
	}{
		{
			name:     "empty batch",
			body:     `[]`,
			wantCode: ejrpc.InvalidRequestCode,
			wantID:   `null`,
		},
		{
			name:     "malformed json",
			body:     `{`,
			wantCode: ejrpc.ParseErrorCode,
			wantID:   `1`,
		},
		{
			name:     "invalid version echoes string id",
			body:     `{"jsonrpc":"1.0","method":"eth_chainId","id":"abc"}`,
			wantCode: ejrpc.ParseErrorCode,
			wantID:   `"abc"`,
		},
	}

	type rpcErrItem struct {
		Jsonrpc string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Error   *struct {
			Code    ejrpc.ErrorCode `json:"code"`
			Message string          `json:"message"`
		} `json:"error"`
	}

	assertRPCError := func(t *testing.T, status int, rawBody []byte, wantCode ejrpc.ErrorCode, wantID string) {
		t.Helper()
		require.Equal(t, consts.StatusOK, status)
		var resp rpcErrItem
		require.NoError(t, json.Unmarshal(rawBody, &resp), "body=%s", string(rawBody))
		require.Equal(t, "2.0", resp.Jsonrpc)
		require.NotNil(t, resp.Error, "body=%s", string(rawBody))
		require.Equal(t, wantCode, resp.Error.Code, "body=%s", string(rawBody))
		require.Equal(t, wantID, strings.TrimSpace(string(resp.ID)), "body=%s", string(rawBody))
	}

	for _, tc := range singleCases {
		t.Run("ServeHTTP/"+tc.name, func(t *testing.T) {
			c := serveForTest(t, lbi, "1", tc.body)
			assertRPCError(t, c.Response.StatusCode(), c.Response.Body(), tc.wantCode, tc.wantID)
		})

		t.Run("HertzEngine/"+tc.name, func(t *testing.T) {
			w := ut.PerformRequest(
				engine,
				consts.MethodPost,
				"/1",
				&ut.Body{Body: strings.NewReader(tc.body), Len: len(tc.body)},
				ut.Header{Key: "Content-Type", Value: "application/json"},
			)
			assertRPCError(t, w.Code, w.Body.Bytes(), tc.wantCode, tc.wantID)
		})
	}

	batchCases := []struct {
		name    string
		body    string
		wantIDs []string
	}{
		{
			name:    "single null batch",
			body:    `[null]`,
			wantIDs: []string{`null`},
		},
		{
			name:    "multi element batch with null and id",
			body:    `[null,{"id":9}]`,
			wantIDs: []string{`null`, `9`},
		},
	}

	assertBatchError := func(t *testing.T, status int, rawBody []byte, wantIDs []string) {
		t.Helper()
		require.Equal(t, consts.StatusOK, status)
		var resp []rpcErrItem
		require.NoError(t, json.Unmarshal(rawBody, &resp), "body=%s", string(rawBody))
		require.Len(t, resp, len(wantIDs), "body=%s", string(rawBody))
		for i, wantID := range wantIDs {
			require.Equal(t, "2.0", resp[i].Jsonrpc)
			require.NotNil(t, resp[i].Error, "item %d body=%s", i, string(rawBody))
			require.Equal(t, ejrpc.InvalidRequestCode, resp[i].Error.Code, "item %d body=%s", i, string(rawBody))
			require.Equal(t, wantID, strings.TrimSpace(string(resp[i].ID)), "item %d body=%s", i, string(rawBody))
		}
	}

	for _, tc := range batchCases {
		t.Run("ServeHTTP/"+tc.name, func(t *testing.T) {
			c := serveForTest(t, lbi, "1", tc.body)
			assertBatchError(t, c.Response.StatusCode(), c.Response.Body(), tc.wantIDs)
		})

		t.Run("HertzEngine/"+tc.name, func(t *testing.T) {
			w := ut.PerformRequest(
				engine,
				consts.MethodPost,
				"/1",
				&ut.Body{Body: strings.NewReader(tc.body), Len: len(tc.body)},
				ut.Header{Key: "Content-Type", Value: "application/json"},
			)
			assertBatchError(t, w.Code, w.Body.Bytes(), tc.wantIDs)
		})
	}
}

func TestServeHTTPUpstream502And504ResetBodyAndHeaders(t *testing.T) {
	log.InitLogger("error")

	cases := []struct {
		name           string
		upstreamStatus int
		upstreamBody   string
		wantStatus     int
		wantCode       ejrpc.ErrorCode
		wantData       string
	}{
		{
			name:           "upstream 502 with non-empty text body and gzip header",
			upstreamStatus: http.StatusBadGateway,
			upstreamBody:   "upstream bad gateway text",
			wantStatus:     consts.StatusBadGateway,
			wantCode:       ejrpc.InternalErrorCode,
			wantData:       "reverse proxy bad gateway",
		},
		{
			name:           "upstream 504 with non-empty html body and gzip header",
			upstreamStatus: http.StatusGatewayTimeout,
			upstreamBody:   "<html>504 timeout</html>",
			wantStatus:     consts.StatusGatewayTimeout,
			wantCode:       ejrpc.ExtWaitingTargetResponseTimeout,
			wantData:       "reverse proxy gateway timeout",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/html")
				w.Header().Set("Content-Encoding", "gzip")
				w.WriteHeader(tc.upstreamStatus)
				_, _ = w.Write([]byte(tc.upstreamBody))
			}))
			defer srv.Close()

			node := nodeFromTestServer(t, "state", srv, discovery.NodeTypeState)
			lbi := &LoadBalancer{
				Config:             types.Config{DefaultRPCTimeout: 1000},
				NodeSelector:       &retryTestSelector{state: node},
				chainVersionRouter: NewChainVersionRouter(),
			}

			c := app.NewContext(0)
			c.Request.SetRequestURI("http://proxy.local/1")
			c.Request.Header.SetMethod(consts.MethodPost)
			c.Request.Header.SetContentTypeBytes([]byte("application/json"))
			c.Request.SetBody([]byte(`{"jsonrpc":"2.0","method":"eth_call","params":[],"id":42}`))

			lbi.ServeHTTP(context.Background(), c, "1")

			require.Equal(t, tc.wantStatus, c.Response.StatusCode())
			require.Empty(t, c.Response.Header.Get("Content-Encoding"), "stale upstream Content-Encoding must be cleared")
			require.NotContains(t, string(c.Response.Body()), tc.upstreamBody)

			var resp struct {
				Jsonrpc string          `json:"jsonrpc"`
				ID      json.RawMessage `json:"id"`
				Error   *struct {
					Code ejrpc.ErrorCode `json:"code"`
					Data string          `json:"data"`
				} `json:"error"`
			}
			require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
			require.NotNil(t, resp.Error)
			require.Equal(t, tc.wantCode, resp.Error.Code)
			require.Equal(t, tc.wantData, resp.Error.Data)
			require.Equal(t, "42", strings.TrimSpace(string(resp.ID)))
		})
	}
}

type chunkedBodyReader struct {
	r io.Reader
}

func (c chunkedBodyReader) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

func TestChunkedGetLatestBlockDoesNotCorruptMirror(t *testing.T) {
	log.InitLogger("error")

	upstreamGot := make(chan []byte, 1)
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		upstreamGot <- body
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":99,"result":{"height":"0x1234"}}`))
	}))
	defer upstreamSrv.Close()

	mirrorGot := make(chan []byte, 1)
	mirrorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mirrorGot <- body
		w.WriteHeader(http.StatusOK)
	}))
	defer mirrorSrv.Close()

	cfg := types.DefaultConfig()
	cfg.Processor.RequestMirror.Enable = true
	heightMap := jrpc.NewHeightMap()
	height := hexutil.Big(*big.NewInt(0x1234))
	heightMap.SetHeight("1", &height)

	lbi := NewLoadBalancer(
		context.Background(),
		cfg,
		heightMap,
		jrpc.NewMirrorLimiter(),
		make(chan *discovery.TargetNode),
		make(chan *discovery.ChainHeight),
		make(chan *discovery.Gateway),
		make(chan *discovery.MirrorTarget),
		make(chan *discovery.ChainVersion),
	)

	upstreamNode := nodeFromTestServer(t, "state-1", upstreamSrv, discovery.NodeTypeState)
	upstreamNode.SetState(lbnode.StateAvailable)
	require.NoError(t, lbi.NodeSelector.UpsertNode(context.Background(), "1", discovery.NodeTypeState, upstreamNode))
	require.NoError(t, lbi.NodeSelector.UpdateChainHeight(context.Background(), "1", &height))

	mirrorURL, err := url.Parse(mirrorSrv.URL)
	require.NoError(t, err)
	mirrorPort, err := strconv.Atoi(mirrorURL.Port())
	require.NoError(t, err)
	lbi.MirrorMap.AddMirrorTarget("1", mirrorURL.Host, &discovery.MirrorTarget{
		ChainId: "1",
		AddrKey: mirrorURL.Host,
		Address: mirrorURL.Hostname(),
		Port:    mirrorPort,
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	hz := server.Default(
		server.WithListener(ln),
		server.WithKeepAlive(false),
		server.WithExitWaitTime(200*time.Millisecond),
	)
	hz.GET("/status", func(_ context.Context, c *app.RequestContext) {
		c.SetStatusCode(consts.StatusOK)
	})
	hz.POST("/:chainId", func(ctx context.Context, c *app.RequestContext) {
		lbi.ServeHTTP(ctx, c, c.Param("chainId"))
	})

	runErr := make(chan error, 1)
	go func() { runErr <- hz.Run() }()
	t.Cleanup(func() {
		require.NoError(t, hz.Shutdown(context.Background()))
		select {
		case err := <-runErr:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("hertz test server did not stop after Shutdown")
		}
	})

	httpClient := &http.Client{
		Transport: &http.Transport{DisableKeepAlives: true},
		Timeout:   5 * time.Second,
	}
	baseURL := "http://" + ln.Addr().String()
	require.Eventually(t, func() bool {
		resp, err := httpClient.Get(baseURL + "/status")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 5*time.Second, 20*time.Millisecond)

	origBody := `{"jsonrpc":"2.0", "method":"getLatestBlock", "params":[], "padding":"0123456789abcdef0123456789abcdef", "id":99}`
	req, err := http.NewRequest(http.MethodPost, baseURL+"/1", chunkedBodyReader{r: strings.NewReader(origBody)})
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.ContentLength = -1
	req.TransferEncoding = []string{"chunked"}

	resp, err := httpClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "resp=%s", string(respBytes))

	select {
	case got := <-upstreamGot:
		var parsed struct {
			Method string          `json:"method"`
			ID     json.RawMessage `json:"id"`
			Params []string        `json:"params"`
		}
		require.NoError(t, json.Unmarshal(got, &parsed), "upstream body=%s", string(got))
		require.Equal(t, "getBlockByHeight", parsed.Method)
		require.Equal(t, "99", strings.TrimSpace(string(parsed.ID)))
		require.Equal(t, []string{"0x1234"}, parsed.Params)
	case <-time.After(3 * time.Second):
		t.Fatal("upstream never received rewritten request")
	}

	select {
	case got := <-mirrorGot:
		require.Equal(t, origBody, string(got), "mirror must receive exact, uncorrupted original chunked body")
	case <-time.After(3 * time.Second):
		t.Fatal("mirror never received original request")
	}
}

func targetNodeFromServer(t *testing.T, srv *httptest.Server) *discovery.TargetNode {
	t.Helper()
	host, portStr, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(portStr)
	require.NoError(t, err)
	return &discovery.TargetNode{
		ChainId:   "1",
		NodeKey:   "n1",
		Address:   host,
		Port:      port,
		Weight:    100,
		NodeType:  discovery.NodeTypeState,
		Source:    "official",
		StateType: lbnode.StateAvailable,
	}
}

func TestCheckNodeHealthCancelsDuringInFlightProbe(t *testing.T) {
	log.InitLogger("error")

	probeStarted := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Consume request body so net/http detects peer close via r.Context().Done().
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case probeStarted <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	hc := NewNodeHealthChecker(5*time.Second, 30*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := hc.CheckNodeHealth(ctx, targetNodeFromServer(t, srv))
		errCh <- err
	}()

	select {
	case <-probeStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("health check probe never started")
	}

	cancelAt := time.Now()
	cancel()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
		require.Less(t, time.Since(cancelAt), 300*time.Millisecond)
	case <-time.After(3 * time.Second):
		t.Fatal("CheckNodeHealth did not return promptly after canceling in-flight probe")
	}
}

func TestCheckNodeHealthCancelsDuringRetryBackoff(t *testing.T) {
	log.InitLogger("error")

	attemptDone := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusInternalServerError)
		select {
		case attemptDone <- struct{}{}:
		default:
		}
	}))
	defer srv.Close()

	hc := NewNodeHealthChecker(2*time.Second, 30*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := hc.CheckNodeHealth(ctx, targetNodeFromServer(t, srv))
		errCh <- err
	}()

	select {
	case <-attemptDone:
	case <-time.After(3 * time.Second):
		t.Fatal("first health check attempt never completed")
	}

	// Give CheckNodeHealth a moment to enter the 5-second retry timer.
	time.Sleep(30 * time.Millisecond)

	cancelAt := time.Now()
	cancel()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
		require.Less(t, time.Since(cancelAt), 300*time.Millisecond)
	case <-time.After(3 * time.Second):
		t.Fatal("CheckNodeHealth did not return promptly after canceling during retry backoff")
	}
}

func TestNodeGenerationsBumpWithContextAndForgetCancel(t *testing.T) {
	gens := newNodeGenerations()
	idA := nodeIdentity{chainId: "1", nodeKey: "n1", native: false}
	idB := nodeIdentity{chainId: "1", nodeKey: "n2", native: false}
	idANative := nodeIdentity{chainId: "1", nodeKey: "n1", native: true}

	gen1, ctx1, cancel1 := gens.BumpWithContext(context.Background(), idA)
	defer cancel1()
	_, ctxB, cancelB := gens.BumpWithContext(context.Background(), idB)
	defer cancelB()
	_, ctxANative, cancelANative := gens.BumpWithContext(context.Background(), idANative)
	defer cancelANative()

	require.NoError(t, ctx1.Err())
	require.NoError(t, ctxB.Err())
	require.NoError(t, ctxANative.Err())

	gen2, ctx2, cancel2 := gens.BumpWithContext(context.Background(), idA)
	defer cancel2()
	require.Greater(t, gen2, gen1)
	require.ErrorIs(t, ctx1.Err(), context.Canceled, "BumpWithContext must cancel prior context for same nodeIdentity")
	require.NoError(t, ctx2.Err())
	require.NoError(t, ctxB.Err(), "other nodeKey must remain unaffected")
	require.NoError(t, ctxANative.Err(), "native namespace must remain unaffected")

	gens.Forget(idA)
	require.ErrorIs(t, ctx2.Err(), context.Canceled, "Forget must cancel active context for nodeIdentity")
	require.NoError(t, ctxB.Err(), "Forget must not affect other nodeKey")
	require.NoError(t, ctxANative.Err(), "Forget must not affect native namespace")
}

func TestProcessHealthCheckRejectsOversizedBody(t *testing.T) {
	log.InitLogger("error")

	const totalStreamBytes = 128 << 20
	var serverWritten int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)

		prefix := []byte(`{"jsonrpc":"2.0","id":1,"result":"`)
		n, err := w.Write(prefix)
		serverWritten += int64(n)
		if err != nil {
			return
		}

		chunk := bytes.Repeat([]byte("a"), 64<<10)
		flusher, _ := w.(http.Flusher)
		for serverWritten < totalStreamBytes {
			select {
			case <-r.Context().Done():
				return
			default:
			}
			n, err = w.Write(chunk)
			serverWritten += int64(n)
			if err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		_, _ = w.Write([]byte(`"}`))
	}))
	defer srv.Close()

	hc := NewNodeHealthChecker(5*time.Second, 5*time.Second)
	node := newNodeForServer(t, srv, "official")

	require.False(t, hc.processHealthCheck(node), "oversized response must fail health check")
	// Close stops the handler before reading serverWritten so the check is race-free.
	srv.Close()
	require.Less(t, serverWritten, int64(totalStreamBytes), "client must stop reading once maxHealthCheckRespBytes is exceeded")
}

func TestCheckNodeHealthQueueCongestionDoesNotStarveHealthyNodes(t *testing.T) {
	log.InitLogger("error")

	t.Run("queued healthy node still passes after wave 1 releases probeSem", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			time.Sleep(80 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"height":1},"id":1}`))
		}))
		defer srv.Close()

		// 100ms queue wait + 80ms probe = 180ms > 140ms maxWaitTime, so the node
		// passes only if queue wait does not consume maxWaitTime.
		hc := NewNodeHealthChecker(5*time.Second, 140*time.Millisecond)
		for i := 0; i < cap(hc.probeSem); i++ {
			hc.probeSem <- struct{}{}
		}
		go func() {
			time.Sleep(100 * time.Millisecond)
			for i := 0; i < cap(hc.probeSem); i++ {
				<-hc.probeSem
			}
		}()

		start := time.Now()
		node, err := hc.CheckNodeHealth(context.Background(), targetNodeFromServer(t, srv))
		elapsed := time.Since(start)
		require.NoError(t, err)
		require.NotNil(t, node)
		require.GreaterOrEqual(t, elapsed, 170*time.Millisecond)
	})

	t.Run("canceling ctx while queued on full probeSem returns promptly", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		hc := NewNodeHealthChecker(5*time.Second, 30*time.Second)
		for i := 0; i < cap(hc.probeSem); i++ {
			hc.probeSem <- struct{}{}
		}
		t.Cleanup(func() {
			for len(hc.probeSem) > 0 {
				<-hc.probeSem
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := hc.CheckNodeHealth(ctx, targetNodeFromServer(t, srv))
			errCh <- err
		}()

		time.Sleep(25 * time.Millisecond)
		cancelAt := time.Now()
		cancel()

		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
			require.Less(t, time.Since(cancelAt), 300*time.Millisecond)
		case <-time.After(3 * time.Second):
			t.Fatal("CheckNodeHealth did not abort promptly when canceled while waiting on probeSem")
		}
	})

	t.Run("failing node still times out at maxWaitTime", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv.Close()

		hc := NewNodeHealthChecker(2*time.Second, 120*time.Millisecond)
		start := time.Now()
		node, err := hc.CheckNodeHealth(context.Background(), targetNodeFromServer(t, srv))
		elapsed := time.Since(start)

		require.Nil(t, node)
		require.Error(t, err)
		require.NotErrorIs(t, err, context.Canceled)
		require.Contains(t, err.Error(), "health check failed after")
		require.GreaterOrEqual(t, elapsed, 100*time.Millisecond)
		require.Less(t, elapsed, 600*time.Millisecond)
	})
}

func TestNodeGenerationsCleanupAndDiscardIfCurrent(t *testing.T) {
	gens := newNodeGenerations()
	idA := nodeIdentity{chainId: "1", nodeKey: "failed-node"}
	idB := nodeIdentity{chainId: "1", nodeKey: "superseded-node"}

	// Cleanup + DiscardIfCurrent on a failed probe empties both maps.
	genA, ctxA, cleanupA := gens.BumpWithContext(context.Background(), idA)
	require.Len(t, gens.gens, 1)
	require.Len(t, gens.cancels, 1)
	require.True(t, gens.DiscardIfCurrent(idA, genA))
	cleanupA()
	require.ErrorIs(t, ctxA.Err(), context.Canceled)
	require.Empty(t, gens.cancels)
	require.Empty(t, gens.gens)

	// Stale cleanup or DiscardIfCurrent must leave a newer generation intact.
	genB1, ctxB1, cleanupB1 := gens.BumpWithContext(context.Background(), idB)
	genB2, ctxB2, cleanupB2 := gens.BumpWithContext(context.Background(), idB)
	require.ErrorIs(t, ctxB1.Err(), context.Canceled)
	require.NoError(t, ctxB2.Err())

	require.False(t, gens.DiscardIfCurrent(idB, genB1))
	cleanupB1()
	require.NoError(t, ctxB2.Err(), "stale cleanup must not cancel newer generation")
	require.Len(t, gens.gens, 1)
	require.Len(t, gens.cancels, 1)

	// Applying the newer generation clears its cancel entry; cleanupB2 is idempotent.
	require.True(t, gens.ApplyIfCurrent(idB, genB2, func() {}))
	require.Empty(t, gens.cancels)
	cleanupB2()
	require.Empty(t, gens.cancels)
}

func healthCheckCounterValue(t *testing.T, chainID, nodeKey, status string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, mf := range families {
		if mf.GetName() != "jrpcx_rpc_health_check_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			matched := 0
			for _, lp := range m.GetLabel() {
				switch lp.GetName() {
				case "chain_id":
					if lp.GetValue() == chainID {
						matched++
					}
				case "node_key":
					if lp.GetValue() == nodeKey {
						matched++
					}
				case "status":
					if lp.GetValue() == status {
						matched++
					}
				}
			}
			if matched == 3 {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestCheckNodeHealthDoesNotCountRetryWhenBudgetTooShort(t *testing.T) {
	log.InitLogger("error")

	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		attempts.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	tn := targetNodeFromServer(t, srv)
	tn.NodeKey = "no-retry-short-budget"
	beforeRetry := healthCheckCounterValue(t, tn.ChainId, tn.NodeKey, "retry")
	beforeTimeout := healthCheckCounterValue(t, tn.ChainId, tn.NodeKey, "timeout")

	hc := NewNodeHealthChecker(2*time.Second, 150*time.Millisecond)
	start := time.Now()
	node, err := hc.CheckNodeHealth(context.Background(), tn)
	elapsed := time.Since(start)

	require.Nil(t, node)
	require.Error(t, err)
	require.Equal(t, int32(1), attempts.Load(), "only 1 attempt should execute when maxWaitTime < retryInterval")
	require.GreaterOrEqual(t, elapsed, 130*time.Millisecond)
	require.Less(t, elapsed, 600*time.Millisecond)

	afterRetry := healthCheckCounterValue(t, tn.ChainId, tn.NodeKey, "retry")
	afterTimeout := healthCheckCounterValue(t, tn.ChainId, tn.NodeKey, "timeout")
	require.Equal(t, beforeRetry, afterRetry, "retry counter must not increment when no second probe will run")
	require.Equal(t, beforeTimeout+1, afterTimeout, "timeout counter should increment once")
}

func TestPartialAndInvalidBatchHandling(t *testing.T) {
	log.InitLogger("error")

	var upstreamCalls atomic.Int32
	var lastUpstreamBody atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		upstreamCalls.Add(1)
		lastUpstreamBody.Store(string(body))

		var reqs []struct {
			ID json.RawMessage `json:"id"`
		}
		if err := json.Unmarshal(body, &reqs); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		type respItem struct {
			Jsonrpc string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Result  string          `json:"result"`
		}
		resps := make([]respItem, 0, len(reqs))
		for _, req := range reqs {
			resps = append(resps, respItem{
				Jsonrpc: "2.0",
				ID:      req.ID,
				Result:  "0xa4b1",
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resps)
	}))
	defer srv.Close()

	node := nodeFromTestServer(t, "state", srv, discovery.NodeTypeState)
	cfg := types.DefaultConfig()
	lbi := &LoadBalancer{
		Config:              cfg,
		NodeSelector:        &retryTestSelector{state: node},
		chainVersionRouter:  NewChainVersionRouter(),
		preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
		postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
	}

	t.Run("partially invalid batches forward only valid elements and splice results", func(t *testing.T) {
		for _, body := range []string{
			`[null, {"jsonrpc":"2.0","method":"eth_chainId","id":9}]`,
			`[1, {"jsonrpc":"2.0","method":"eth_chainId","id":9}]`,
		} {
			c := serveForTest(t, lbi, "1", body)
			require.Equal(t, consts.StatusOK, c.Response.StatusCode())
			require.Equal(t, `[{"jsonrpc":"2.0","method":"eth_chainId","id":9}]`, lastUpstreamBody.Load())

			var resp []struct {
				Jsonrpc string          `json:"jsonrpc"`
				ID      json.RawMessage `json:"id"`
				Result  string          `json:"result"`
				Error   *struct {
					Code ejrpc.ErrorCode `json:"code"`
				} `json:"error"`
			}
			require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
			require.Len(t, resp, 2)

			require.Equal(t, "2.0", resp[0].Jsonrpc)
			require.NotNil(t, resp[0].Error)
			require.Equal(t, ejrpc.InvalidRequestCode, resp[0].Error.Code)
			require.Equal(t, "null", strings.TrimSpace(string(resp[0].ID)))

			require.Equal(t, "2.0", resp[1].Jsonrpc)
			require.Nil(t, resp[1].Error)
			require.Equal(t, "9", strings.TrimSpace(string(resp[1].ID)))
			require.Equal(t, "0xa4b1", resp[1].Result)
		}
	})

	t.Run("unsupported id types sanitize to null", func(t *testing.T) {
		callsBefore := upstreamCalls.Load()
		c := serveForTest(t, lbi, "1", `[{"id":{}},{"id":[1]},{"id":true},{"id":"ok"}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Equal(t, callsBefore, upstreamCalls.Load(), "all-invalid batch must not hit upstream")

		var resp []struct {
			ID    json.RawMessage `json:"id"`
			Error *struct {
				Code ejrpc.ErrorCode `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
		require.Len(t, resp, 4)
		wantIDs := []string{`null`, `null`, `null`, `"ok"`}
		for i, wantID := range wantIDs {
			require.NotNil(t, resp[i].Error)
			require.Equal(t, ejrpc.InvalidRequestCode, resp[i].Error.Code)
			require.Equal(t, wantID, strings.TrimSpace(string(resp[i].ID)))
		}
	})

	t.Run("oversized invalid batch returns single bounded error object", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteByte('[')
		for i := 0; i < maxInvalidBatchElements+1; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`{}`)
		}
		sb.WriteByte(']')

		callsBefore := upstreamCalls.Load()
		c := serveForTest(t, lbi, "1", sb.String())
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Equal(t, callsBefore, upstreamCalls.Load(), "oversized invalid batch must not hit upstream")

		var resp struct {
			Jsonrpc string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Error   *struct {
				Code ejrpc.ErrorCode `json:"code"`
				Data string          `json:"data"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
		require.Equal(t, "2.0", resp.Jsonrpc)
		require.Equal(t, "null", strings.TrimSpace(string(resp.ID)))
		require.NotNil(t, resp.Error)
		require.Equal(t, ejrpc.InvalidRequestCode, resp.Error.Code)
		require.Equal(t, "invalid batch exceeds maximum size", resp.Error.Data)
	})

	t.Run("oversized valid batch forwards untouched to upstream", func(t *testing.T) {
		const count = maxInvalidBatchElements + 1
		var sb strings.Builder
		sb.WriteByte('[')
		for i := 0; i < count; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`{"jsonrpc":"2.0","method":"eth_chainId","id":`)
			sb.WriteString(strconv.Itoa(i + 1))
			sb.WriteByte('}')
		}
		sb.WriteByte(']')
		fullBody := sb.String()

		callsBefore := upstreamCalls.Load()
		c := serveForTest(t, lbi, "1", fullBody)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Equal(t, callsBefore+1, upstreamCalls.Load())
		require.Equal(t, fullBody, lastUpstreamBody.Load(), "valid batch >1024 elements must be forwarded untouched")

		var resp []struct {
			ID     int    `json:"id"`
			Result string `json:"result"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp))
		require.Len(t, resp, count)
		require.Equal(t, "0xa4b1", resp[count-1].Result)
	})

	t.Run("non-string method preserves valid numeric id", func(t *testing.T) {
		callsBefore := upstreamCalls.Load()
		c := serveForTest(t, lbi, "1", `[{"jsonrpc":"2.0","method":42,"id":9}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Equal(t, callsBefore, upstreamCalls.Load(), "all-invalid batch must not hit upstream")

		var resp []struct {
			Jsonrpc string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Error   *struct {
				Code ejrpc.ErrorCode `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
		require.Len(t, resp, 1)
		require.Equal(t, "2.0", resp[0].Jsonrpc)
		require.NotNil(t, resp[0].Error)
		require.Equal(t, ejrpc.InvalidRequestCode, resp[0].Error.Code)
		require.Equal(t, "9", strings.TrimSpace(string(resp[0].ID)))
	})

	t.Run("partial batch mirrors only validated subset and blocks denied invalid elements", func(t *testing.T) {
		mirrorGot := make(chan string, 1)
		mirrorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			mirrorGot <- string(b)
			w.WriteHeader(http.StatusOK)
		}))
		defer mirrorSrv.Close()

		mirrorURL, err := url.Parse(mirrorSrv.URL)
		require.NoError(t, err)
		mirrorPort, err := strconv.Atoi(mirrorURL.Port())
		require.NoError(t, err)

		mCfg := types.DefaultConfig()
		mCfg.Processor.RequestMirror.Enable = true
		denied := []ejrpc.RPCMethod{"txpool_status"}
		mCfg.Processor.MethodDenied = &denied
		mMap := jrpc.NewMirrorMap()
		mMap.AddMirrorTarget("1", mirrorURL.Host, &discovery.MirrorTarget{
			ChainId: "1",
			AddrKey: mirrorURL.Host,
			Address: mirrorURL.Hostname(),
			Port:    mirrorPort,
		})
		mLB := &LoadBalancer{
			Config:              mCfg,
			MirrorMap:           mMap,
			MirrorLimiter:       jrpc.NewMirrorLimiter(),
			NodeSelector:        &retryTestSelector{state: node},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&mCfg, jrpc.NewHeightMap(), mMap, jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&mCfg),
		}

		body := `[{"jsonrpc":"2.0","method":"txpool_status","id":{}}, {"jsonrpc":"2.0","method":"eth_chainId","id":9}]`
		c := serveForTest(t, mLB, "1", body)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Equal(t, `[{"jsonrpc":"2.0","method":"eth_chainId","id":9}]`, lastUpstreamBody.Load())

		select {
		case got := <-mirrorGot:
			require.Equal(t, `[{"jsonrpc":"2.0","method":"eth_chainId","id":9}]`, got, "rejected denied-method element must never reach mirror")
		case <-time.After(3 * time.Second):
			t.Fatal("mirror never received validated partial batch")
		}

		var resp []struct {
			ID     json.RawMessage `json:"id"`
			Result string          `json:"result"`
			Error  *struct {
				Code ejrpc.ErrorCode `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
		require.Len(t, resp, 2)
		require.NotNil(t, resp[0].Error)
		require.Equal(t, ejrpc.InvalidRequestCode, resp[0].Error.Code)
		require.Equal(t, "null", strings.TrimSpace(string(resp[0].ID)))
		require.Nil(t, resp[1].Error)
		require.Equal(t, "9", strings.TrimSpace(string(resp[1].ID)))
		require.Equal(t, "0xa4b1", resp[1].Result)
	})

	t.Run("partial batch preserves array envelope on no backend and upstream 502", func(t *testing.T) {
		// (a) No backend available -> HTTP 200 array with -32600 and -32603.
		noBackendLB := NewLoadBalancer(
			context.Background(),
			types.DefaultConfig(),
			jrpc.NewHeightMap(),
			jrpc.NewMirrorLimiter(),
			make(chan *discovery.TargetNode),
			make(chan *discovery.ChainHeight),
			make(chan *discovery.Gateway),
			make(chan *discovery.MirrorTarget),
			make(chan *discovery.ChainVersion),
		)
		c := serveForTest(t, noBackendLB, "424242", `[null, {"jsonrpc":"2.0","method":"eth_chainId","id":9}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())

		var noBackendResp []struct {
			ID    json.RawMessage `json:"id"`
			Error *struct {
				Code ejrpc.ErrorCode `json:"code"`
				Data string          `json:"data"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &noBackendResp), "body=%s", string(c.Response.Body()))
		require.Len(t, noBackendResp, 2)
		require.Equal(t, ejrpc.InvalidRequestCode, noBackendResp[0].Error.Code)
		require.Equal(t, "null", strings.TrimSpace(string(noBackendResp[0].ID)))
		require.Equal(t, ejrpc.InternalErrorCode, noBackendResp[1].Error.Code)
		require.Equal(t, "no backends available", noBackendResp[1].Error.Data)
		require.Equal(t, "9", strings.TrimSpace(string(noBackendResp[1].ID)))

		// (b) Upstream HTTP 502 -> HTTP 502 array with -32600 and -32603.
		badGwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("bad gateway"))
		}))
		defer badGwSrv.Close()
		badGwNode := nodeFromTestServer(t, "badgw", badGwSrv, discovery.NodeTypeState)
		badGwLB := &LoadBalancer{
			Config:              cfg,
			NodeSelector:        &retryTestSelector{state: badGwNode},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
		}
		c = serveForTest(t, badGwLB, "1", `[null, {"jsonrpc":"2.0","method":"eth_chainId","id":9}]`)
		require.Equal(t, consts.StatusBadGateway, c.Response.StatusCode())

		var badGwResp []struct {
			ID    json.RawMessage `json:"id"`
			Error *struct {
				Code ejrpc.ErrorCode `json:"code"`
				Data string          `json:"data"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &badGwResp), "body=%s", string(c.Response.Body()))
		require.Len(t, badGwResp, 2)
		require.Equal(t, ejrpc.InvalidRequestCode, badGwResp[0].Error.Code)
		require.Equal(t, "null", strings.TrimSpace(string(badGwResp[0].ID)))
		require.Equal(t, ejrpc.InternalErrorCode, badGwResp[1].Error.Code)
		require.Equal(t, "reverse proxy bad gateway", badGwResp[1].Error.Data)
		require.Equal(t, "9", strings.TrimSpace(string(badGwResp[1].ID)))
	})

	t.Run("partial batch requests identity and decompresses gzip upstream response", func(t *testing.T) {
		var gotAcceptEncoding atomic.Value
		gzipSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			gotAcceptEncoding.Store(r.Header.Get("Accept-Encoding"))
			var gzBuf bytes.Buffer
			gz := gzip.NewWriter(&gzBuf)
			_, _ = gz.Write([]byte(`[{"jsonrpc":"2.0","id":9,"result":"0xa4b1"}]`))
			_ = gz.Close()

			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(gzBuf.Bytes())
		}))
		defer gzipSrv.Close()

		gzipNode := nodeFromTestServer(t, "gzip", gzipSrv, discovery.NodeTypeState)
		gzipLB := &LoadBalancer{
			Config:              cfg,
			NodeSelector:        &retryTestSelector{state: gzipNode},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
		}

		c := app.NewContext(16)
		c.Request.SetRequestURI("http://test.local/1")
		c.Request.Header.SetMethod(consts.MethodPost)
		c.Request.Header.SetContentTypeBytes([]byte("application/json"))
		c.Request.Header.Set("Accept-Encoding", "gzip, br")
		c.Request.SetBody([]byte(`[null, {"jsonrpc":"2.0","method":"eth_chainId","id":9}]`))
		gzipLB.ServeHTTP(context.Background(), c, "1")

		require.Equal(t, "identity", gotAcceptEncoding.Load(), "partial batch must ask upstream for identity encoding")
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Empty(t, c.Response.Header.Get("Content-Encoding"))

		var resp []struct {
			ID     json.RawMessage `json:"id"`
			Result string          `json:"result"`
			Error  *struct {
				Code ejrpc.ErrorCode `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
		require.Len(t, resp, 2)
		require.NotNil(t, resp[0].Error)
		require.Equal(t, ejrpc.InvalidRequestCode, resp[0].Error.Code)
		require.Equal(t, "null", strings.TrimSpace(string(resp[0].ID)))
		require.Nil(t, resp[1].Error)
		require.Equal(t, "9", strings.TrimSpace(string(resp[1].ID)))
		require.Equal(t, "0xa4b1", resp[1].Result)
	})

	t.Run("partial batch matches strictly by ID and drops unsolicited items", func(t *testing.T) {
		partialUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			// Return only ID 2 plus an unsolicited ID 999, omitting ID 1.
			_, _ = w.Write([]byte(`[{"jsonrpc":"2.0","id":2,"result":"0x2"},{"jsonrpc":"2.0","id":999,"result":"0x999"}]`))
		}))
		defer partialUpstream.Close()

		pNode := nodeFromTestServer(t, "partial", partialUpstream, discovery.NodeTypeState)
		pLB := &LoadBalancer{
			Config:              cfg,
			NodeSelector:        &retryTestSelector{state: pNode},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
		}

		c := serveForTest(t, pLB, "1", `[null,{"jsonrpc":"2.0","method":"eth_chainId","id":1},{"jsonrpc":"2.0","method":"eth_blockNumber","id":2}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())

		var resp []struct {
			ID     json.RawMessage `json:"id"`
			Result string          `json:"result"`
			Error  *struct {
				Code ejrpc.ErrorCode `json:"code"`
				Data string          `json:"data"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
		require.Len(t, resp, 3, "unsolicited ID 999 must not appear in merged response")
		require.Equal(t, "null", strings.TrimSpace(string(resp[0].ID)))
		require.Equal(t, ejrpc.InvalidRequestCode, resp[0].Error.Code)
		require.Equal(t, "1", strings.TrimSpace(string(resp[1].ID)))
		require.NotNil(t, resp[1].Error)
		require.Equal(t, ejrpc.InternalErrorCode, resp[1].Error.Code)
		require.Equal(t, "missing upstream batch response", resp[1].Error.Data)
		require.Equal(t, "2", strings.TrimSpace(string(resp[2].ID)))
		require.Nil(t, resp[2].Error)
		require.Equal(t, "0x2", resp[2].Result)
	})

	t.Run("partial batch rejects truncated or oversized upstream responses and normalizes 204", func(t *testing.T) {
		var mode atomic.Int32
		badUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			switch mode.Load() {
			case 0:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":9`)) // truncated JSON object
			case 1:
				w.WriteHeader(http.StatusNoContent) // 204 with no body for a valid call
			case 2:
				w.Header().Set("Content-Type", "application/json")
				var sb strings.Builder
				sb.WriteByte('[')
				for i := 0; i <= maxInvalidBatchElements; i++ {
					if i > 0 {
						sb.WriteByte(',')
					}
					sb.WriteString(`{"jsonrpc":"2.0","id":9,"result":"0x1"}`)
				}
				sb.WriteByte(']')
				_, _ = w.Write([]byte(sb.String()))
			}
		}))
		defer badUpstream.Close()

		bNode := nodeFromTestServer(t, "badup", badUpstream, discovery.NodeTypeState)
		bLB := &LoadBalancer{
			Config:              cfg,
			NodeSelector:        &retryTestSelector{state: bNode},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
		}

		// Case 0: truncated JSON object -> HTTP 200 valid JSON batch error array
		mode.Store(0)
		c := serveForTest(t, bLB, "1", `[null,{"jsonrpc":"2.0","method":"eth_chainId","id":9}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		var resp []struct {
			ID    json.RawMessage `json:"id"`
			Error *struct {
				Code ejrpc.ErrorCode `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
		require.Len(t, resp, 2)
		require.Equal(t, ejrpc.InvalidRequestCode, resp[0].Error.Code)
		require.Equal(t, ejrpc.InternalErrorCode, resp[1].Error.Code)

		// Case 1: upstream 204 for valid call -> normalized to body-bearing 502 with 2-element JSON array
		mode.Store(1)
		c = serveForTest(t, bLB, "1", `[null,{"jsonrpc":"2.0","method":"eth_chainId","id":9}]`)
		require.Equal(t, consts.StatusBadGateway, c.Response.StatusCode())
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
		require.Len(t, resp, 2)
		require.Equal(t, ejrpc.InvalidRequestCode, resp[0].Error.Code)
		require.Equal(t, ejrpc.InternalErrorCode, resp[1].Error.Code)

		// Case 2: oversized (>1024) upstream response array -> rejected cleanly
		mode.Store(2)
		c = serveForTest(t, bLB, "1", `[null,{"jsonrpc":"2.0","method":"eth_chainId","id":9}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.NoError(t, json.Unmarshal(c.Response.Body(), &resp), "body=%s", string(c.Response.Body()))
		require.Len(t, resp, 2)
		require.Equal(t, ejrpc.InvalidRequestCode, resp[0].Error.Code)
		require.Equal(t, ejrpc.InternalErrorCode, resp[1].Error.Code)
	})

	t.Run("partial batch preserves array envelope when valid method is denied and decompresses gzip before -39006 archive retry", func(t *testing.T) {
		// (a) Valid denied method in partial batch -> HTTP 400 array [-32600, -41003], 0 upstream/mirror calls.
		var mirrorHits atomic.Int32
		mirrorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mirrorHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer mirrorSrv.Close()
		mURL, err := url.Parse(mirrorSrv.URL)
		require.NoError(t, err)
		mPort, err := strconv.Atoi(mURL.Port())
		require.NoError(t, err)

		dCfg := types.DefaultConfig()
		dCfg.Processor.RequestMirror.Enable = true
		denied := []ejrpc.RPCMethod{"txpool_status"}
		dCfg.Processor.MethodDenied = &denied
		mMap := jrpc.NewMirrorMap()
		mMap.AddMirrorTarget("1", mURL.Host, &discovery.MirrorTarget{
			ChainId: "1",
			AddrKey: mURL.Host,
			Address: mURL.Hostname(),
			Port:    mPort,
		})

		dLB := &LoadBalancer{
			Config:              dCfg,
			MirrorMap:           mMap,
			MirrorLimiter:       jrpc.NewMirrorLimiter(),
			NodeSelector:        &retryTestSelector{state: node},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&dCfg, jrpc.NewHeightMap(), mMap, jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&dCfg),
		}

		callsBefore := upstreamCalls.Load()
		c := serveForTest(t, dLB, "1", `[null,{"jsonrpc":"2.0","method":"txpool_status","id":9}]`)
		require.Equal(t, consts.StatusBadRequest, c.Response.StatusCode())
		require.Equal(t, callsBefore, upstreamCalls.Load(), "denied partial batch must not hit upstream")
		time.Sleep(30 * time.Millisecond)
		require.Zero(t, mirrorHits.Load(), "denied partial batch must not hit mirror")

		var deniedResp []struct {
			ID    json.RawMessage `json:"id"`
			Error *struct {
				Code ejrpc.ErrorCode `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &deniedResp), "body=%s", string(c.Response.Body()))
		require.Len(t, deniedResp, 2)
		require.Equal(t, "null", strings.TrimSpace(string(deniedResp[0].ID)))
		require.Equal(t, ejrpc.InvalidRequestCode, deniedResp[0].Error.Code)
		require.Equal(t, "9", strings.TrimSpace(string(deniedResp[1].ID)))
		require.Equal(t, ejrpc.ExtMethodNotAllowed, deniedResp[1].Error.Code)

		// (b) Gzipped -39006 from state node triggers archive retry on partial batch.
		stateGzipSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			var gzBuf bytes.Buffer
			gz := gzip.NewWriter(&gzBuf)
			_, _ = gz.Write([]byte(`[{"jsonrpc":"2.0","id":9,"error":{"code":-39006,"message":"state block not found"}}]`))
			_ = gz.Close()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(gzBuf.Bytes())
		}))
		defer stateGzipSrv.Close()

		archiveGzipSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			var gzBuf bytes.Buffer
			gz := gzip.NewWriter(&gzBuf)
			_, _ = gz.Write([]byte(`[{"jsonrpc":"2.0","id":9,"result":"0xabc"}]`))
			_ = gz.Close()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(gzBuf.Bytes())
		}))
		defer archiveGzipSrv.Close()

		rLB := &LoadBalancer{
			Config: cfg,
			NodeSelector: &retryTestSelector{
				state:   nodeFromTestServer(t, "state-gz", stateGzipSrv, discovery.NodeTypeState),
				archive: nodeFromTestServer(t, "arch-gz", archiveGzipSrv, discovery.NodeTypeArchive),
			},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
		}

		c = serveForTest(t, rLB, "1", `[null,{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","0x1"],"id":9}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		var retryResp []struct {
			ID     json.RawMessage `json:"id"`
			Result string          `json:"result"`
			Error  *struct {
				Code ejrpc.ErrorCode `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &retryResp), "body=%s", string(c.Response.Body()))
		require.Len(t, retryResp, 2)
		require.Equal(t, ejrpc.InvalidRequestCode, retryResp[0].Error.Code)
		require.Nil(t, retryResp[1].Error)
		require.Equal(t, "0xabc", retryResp[1].Result)
	})

	t.Run("huge exponent IDs stay compact, unsolicited -39006 skips retry, malformed envelopes and invalid chainID preserve batch", func(t *testing.T) {
		// 1. Huge exponent numeric ID canonicalization stays O(len(token)).
		hugeKey := normalizeJSONRPCIDKey([]byte("1e999999"))
		require.Less(t, len(hugeKey), 32)
		require.Equal(t, hugeKey, normalizeJSONRPCIDKey([]byte("1.00e999999")))
		require.Equal(t, normalizeJSONRPCIDKey([]byte("1")), normalizeJSONRPCIDKey([]byte("1.0")))
		require.Equal(t, normalizeJSONRPCIDKey([]byte("1")), normalizeJSONRPCIDKey([]byte("1e0")))

		// 2. Unsolicited item carrying -39006 must NOT trigger archive retry when matched call succeeded.
		var stateHits, archiveHits atomic.Int32
		unsolStateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			stateHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"jsonrpc":"2.0","id":9,"result":"0xa4b1"},{"jsonrpc":"2.0","id":999,"error":{"code":-39006,"message":"unsolicited"}}]`))
		}))
		defer unsolStateSrv.Close()
		unsolArchSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			archiveHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"jsonrpc":"2.0","id":9,"result":"0xbad"}]`))
		}))
		defer unsolArchSrv.Close()

		uLB := &LoadBalancer{
			Config: cfg,
			NodeSelector: &retryTestSelector{
				state:   nodeFromTestServer(t, "u-state", unsolStateSrv, discovery.NodeTypeState),
				archive: nodeFromTestServer(t, "u-arch", unsolArchSrv, discovery.NodeTypeArchive),
			},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
		}
		c := serveForTest(t, uLB, "1", `[null,{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","0x1"],"id":1e999999}]`)
		// Wait: id in mock above is 9; test id=9 for unsolicited retry suppression first.
		_ = c
		stateHits.Store(0)
		archiveHits.Store(0)
		c = serveForTest(t, uLB, "1", `[null,{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","0x1"],"id":9}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Equal(t, int32(1), stateHits.Load())
		require.Zero(t, archiveHits.Load(), "unsolicited -39006 must not trigger archive retry")

		// 3. Unescaped control character in raw JSON batch must be rejected as -32700 Parse error.
		callsBefore := upstreamCalls.Load()
		c = serveForTest(t, lbi, "1", "[{\"jsonrpc\":\"1.0\",\"method\":\"m\",\"params\":[\"\x01\"]},{\"jsonrpc\":\"2.0\",\"method\":\"eth_chainId\",\"id\":9}]")
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Equal(t, callsBefore, upstreamCalls.Load(), "malformed JSON control char must not execute valid sibling call")
		var parseErrResp struct {
			Error *struct {
				Code ejrpc.ErrorCode `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &parseErrResp))
		require.NotNil(t, parseErrResp.Error)
		require.Equal(t, ejrpc.ParseErrorCode, parseErrResp.Error.Code)

		// 4. Upstream item containing both result and error, or error:{}, must be rejected.
		for _, badPayload := range []string{
			`[{"jsonrpc":"2.0","id":9,"result":"0x1","error":{"code":-32000,"message":"both"}}]`,
			`[{"jsonrpc":"2.0","id":9,"error":{}}]`,
		} {
			ambigSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(badPayload))
			}))
			aLB := &LoadBalancer{
				Config:              cfg,
				NodeSelector:        &retryTestSelector{state: nodeFromTestServer(t, "ambig", ambigSrv, discovery.NodeTypeState)},
				chainVersionRouter:  NewChainVersionRouter(),
				preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
				postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
			}
			c = serveForTest(t, aLB, "1", `[null,{"jsonrpc":"2.0","method":"eth_chainId","id":9}]`)
			ambigSrv.Close()
			require.Equal(t, consts.StatusOK, c.Response.StatusCode())
			var fallbackResp []struct {
				Error *struct {
					Code ejrpc.ErrorCode `json:"code"`
				} `json:"error"`
			}
			require.NoError(t, json.Unmarshal(c.Response.Body(), &fallbackResp))
			require.Len(t, fallbackResp, 2)
			require.Equal(t, ejrpc.InvalidRequestCode, fallbackResp[0].Error.Code)
			require.Equal(t, ejrpc.InternalErrorCode, fallbackResp[1].Error.Code)
		}

		// 5. Invalid chainID ("-blue" -> empty baseChainID) preserves partial-batch array envelope.
		c = serveForTest(t, lbi, "-blue", `[null,{"jsonrpc":"2.0","method":"eth_chainId","id":9}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		var badChainResp []struct {
			ID    json.RawMessage `json:"id"`
			Error *struct {
				Code ejrpc.ErrorCode `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &badChainResp), "body=%s", string(c.Response.Body()))
		require.Len(t, badChainResp, 2)
		require.Equal(t, "null", strings.TrimSpace(string(badChainResp[0].ID)))
		require.Equal(t, ejrpc.InvalidRequestCode, badChainResp[0].Error.Code)
		require.Equal(t, "9", strings.TrimSpace(string(badChainResp[1].ID)))
		require.Equal(t, ejrpc.ParseErrorCode, badChainResp[1].Error.Code)
	})

	t.Run("partial batch preserves resolved calls across retries, rejects scalar params, strips ETag, and coalesces identical node PUTs", func(t *testing.T) {
		// 1. Partial batch with 1 succeeded call + 1 -39006 call + 1 notification:
		// archive retry sends ONLY the -39006 call, and if archive pool is empty,
		// the succeeded call's result is still preserved!
		var statePayloads, archivePayloads []string
		var payloadMu sync.Mutex
		stateMixSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			payloadMu.Lock()
			statePayloads = append(statePayloads, string(b))
			payloadMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("ETag", `"upstream-etag"`)
			w.Header().Set("Content-Digest", "sha-256=:abc:")
			w.Header().Set("Content-MD5", "deadbeef")
			_, _ = w.Write([]byte(`[{"jsonrpc":"2.0","id":1,"result":"0x111"},{"jsonrpc":"2.0","id":2,"error":{"code":-39006,"message":"not in state"}}]`))
		}))
		defer stateMixSrv.Close()

		archMixSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			payloadMu.Lock()
			archivePayloads = append(archivePayloads, string(b))
			payloadMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("ETag", `"arch-etag"`)
			_, _ = w.Write([]byte(`[{"jsonrpc":"2.0","id":2,"result":"0x222"}]`))
		}))
		defer archMixSrv.Close()

		mixBatch := `[null,{"jsonrpc":"2.0","method":"eth_chainId","id":1},{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","0x1"],"id":2},{"jsonrpc":"2.0","method":"eth_blockNumber"}]`

		// (a) With archive node present: archive receives ONLY id=2 (not id=1 or notification).
		mixLB := &LoadBalancer{
			Config: cfg,
			NodeSelector: &retryTestSelector{
				state:   nodeFromTestServer(t, "mix-state", stateMixSrv, discovery.NodeTypeState),
				archive: nodeFromTestServer(t, "mix-arch", archMixSrv, discovery.NodeTypeArchive),
			},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
		}
		c := serveForTest(t, mixLB, "1", mixBatch)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Empty(t, c.Response.Header.Get("ETag"))
		require.Empty(t, c.Response.Header.Get("Content-Digest"))
		require.Empty(t, c.Response.Header.Get("Content-MD5"))
		payloadMu.Lock()
		require.Len(t, archivePayloads, 1)
		require.Equal(t, `[{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","0x1"],"id":2}]`, archivePayloads[0])
		payloadMu.Unlock()

		var mixResp []struct {
			ID     json.RawMessage `json:"id"`
			Result string          `json:"result"`
			Error  *struct {
				Code ejrpc.ErrorCode `json:"code"`
				Data string          `json:"data"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(c.Response.Body(), &mixResp), "body=%s", string(c.Response.Body()))
		require.Len(t, mixResp, 3)
		require.Equal(t, ejrpc.InvalidRequestCode, mixResp[0].Error.Code)
		require.Equal(t, "0x111", mixResp[1].Result)
		require.Equal(t, "0x222", mixResp[2].Result)

		// (b) Without archive node: id=1's "0x111" success is STILL preserved while id=2 gets "no backends available"!
		noArchLB := &LoadBalancer{
			Config:              cfg,
			NodeSelector:        &retryTestSelector{state: nodeFromTestServer(t, "mix-state-only", stateMixSrv, discovery.NodeTypeState)},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
		}
		c = serveForTest(t, noArchLB, "1", mixBatch)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.NoError(t, json.Unmarshal(c.Response.Body(), &mixResp), "body=%s", string(c.Response.Body()))
		require.Len(t, mixResp, 3)
		require.Equal(t, ejrpc.InvalidRequestCode, mixResp[0].Error.Code)
		require.Equal(t, "0x111", mixResp[1].Result)
		require.NotNil(t, mixResp[2].Error)
		require.Equal(t, "no backends available", mixResp[2].Error.Data)

		// 2. Scalar params in notification-shaped element must be rejected as -32600 (never forwarded).
		callsBefore := upstreamCalls.Load()
		c = serveForTest(t, lbi, "1", `[null,{"jsonrpc":"2.0","method":"m","params":42}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Equal(t, callsBefore, upstreamCalls.Load(), "scalar params element must not be forwarded upstream")
		require.NoError(t, json.Unmarshal(c.Response.Body(), &mixResp), "body=%s", string(c.Response.Body()))
		require.Len(t, mixResp, 2)
		require.Equal(t, ejrpc.InvalidRequestCode, mixResp[0].Error.Code)
		require.Equal(t, ejrpc.InvalidRequestCode, mixResp[1].Error.Code)

		// 3. Coalescing identical TargetNode PUTs preserves in-flight check context;
		// changed spec cancels immediately.
		gens := newNodeGenerations()
		nID := nodeIdentity{chainId: "1", nodeKey: "n1"}
		spec1 := &discovery.TargetNode{ChainId: "1", NodeKey: "n1", Address: "10.0.0.1", Port: 8545, NodeType: discovery.NodeTypeState, StateType: 1}
		gen1, ctx1, clean1, coal1 := gens.BumpOrCoalesceWithContext(context.Background(), nID, spec1)
		defer clean1()
		require.False(t, coal1)
		genDup, ctxDup, cleanDup, coal2 := gens.BumpOrCoalesceWithContext(context.Background(), nID, spec1)
		require.True(t, coal2)
		require.Equal(t, gen1, genDup)
		require.Nil(t, ctxDup)
		require.Nil(t, cleanDup)
		require.NoError(t, ctx1.Err(), "identical PUT must not cancel queued check")

		specChanged := *spec1
		specChanged.Port = 8546
		gen3, ctx3, clean3, coal3 := gens.BumpOrCoalesceWithContext(context.Background(), nID, &specChanged)
		defer clean3()
		require.False(t, coal3)
		require.Greater(t, gen3, gen1)
		require.ErrorIs(t, ctx1.Err(), context.Canceled, "changed spec PUT must cancel prior check")
		require.NoError(t, ctx3.Err())

		// 4. Huge exponent IDs (1e999999 > math.MaxFloat64) work consistently on arm64 & amd64
		// across partial batches, backslash-escaped valid batches, and invalid-method objects.
		hugeEchoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			require.Contains(t, string(b), "1e999999")
			_, _ = w.Write([]byte(`[{"jsonrpc":"2.0","id":1.0e999999,"result":"0xa4b1"}]`))
		}))
		defer hugeEchoSrv.Close()
		hugeLB := &LoadBalancer{
			Config:              cfg,
			NodeSelector:        &retryTestSelector{state: nodeFromTestServer(t, "huge-id", hugeEchoSrv, discovery.NodeTypeState)},
			chainVersionRouter:  NewChainVersionRouter(),
			preProcessorsHertz:  jrpc.GetPreProcessorHertz(&cfg, jrpc.NewHeightMap(), jrpc.NewMirrorMap(), jrpc.NewMirrorLimiter()),
			postProcessorsHertz: jrpc.GetPostProcessorHertz(&cfg),
		}

		c = serveForTest(t, hugeLB, "1", `[null,{"jsonrpc":"2.0","method":"eth_chainId","id":1e999999}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Contains(t, string(c.Response.Body()), `"result":"0xa4b1"`, "body=%s", string(c.Response.Body()))

		c = serveForTest(t, hugeLB, "1", `[{"jsonrpc":"2.0","method":"eth_call","params":["a\"b"],"id":1e999999}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Contains(t, string(c.Response.Body()), `"result":"0xa4b1"`, "body=%s", string(c.Response.Body()))

		c = serveForTest(t, hugeLB, "1", `[{"jsonrpc":"2.0","method":42,"id":1e999999}]`)
		require.Equal(t, consts.StatusOK, c.Response.StatusCode())
		require.Contains(t, string(c.Response.Body()), `"id":1e999999`, "body=%s", string(c.Response.Body()))

		// 5. MirrorMap cleans up old URL limiter on empty-endpoint delete and in-place URL update.
		mm := jrpc.NewMirrorMap()
		ml := jrpc.NewMirrorLimiter()
		one := 1
		require.True(t, jrpc.UpsertMirrorTarget(mm, ml, "1", "subkey1", &discovery.MirrorTarget{
			ChainId: "1", AddrKey: "subkey1", Address: "127.0.0.1", Port: 19545, RateLimit: &one,
		}))
		require.True(t, ml.Allow("1", "http://127.0.0.1:19545"))
		require.False(t, ml.Allow("1", "http://127.0.0.1:19545"))

		// In-place update of subkey1 to port 19546 must clear 19545's exhausted limiter.
		require.True(t, jrpc.UpsertMirrorTarget(mm, ml, "1", "subkey1", &discovery.MirrorTarget{
			ChainId: "1", AddrKey: "subkey1", Address: "127.0.0.1", Port: 19546, RateLimit: &one,
		}))
		require.True(t, ml.Allow("1", "http://127.0.0.1:19545"), "old endpoint limiter must be removed on in-place update")
		require.True(t, ml.Allow("1", "http://127.0.0.1:19546"))
		require.False(t, ml.Allow("1", "http://127.0.0.1:19546"))

		// Delete without decoded Address/Port (mirrorURL="") must still remove 19546's limiter via existing target.
		jrpc.RemoveMirrorTarget(mm, ml, "1", "subkey1", "")
		require.True(t, ml.Allow("1", "http://127.0.0.1:19546"), "limiter must be cleared even when delete event lacks Address/Port")
	})
}

func TestPrepareParsedBatchValidFastPathZeroAllocs(t *testing.T) {
	c := app.NewContext(0)
	c.Request.SetBody([]byte(`[{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":1},{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":"two"}]`))
	raw, reqs, _, err := ejrpc.ParseRequest(&c.Request)
	require.NoError(t, err)
	require.Len(t, reqs, 2)

	lbi := &LoadBalancer{}
	rc := &types.RequestContext{
		RawRequestBody: raw,
		RequestBody:    reqs,
		IsBatch:        true,
	}

	allocs := testing.AllocsPerRun(100, func() {
		lbi.prepareParsedBatch(rc)
	})
	require.Zero(t, allocs, "valid parsed batch fast path must make 0 allocations")
	require.NoError(t, rc.Error)
	require.Nil(t, rc.PartialBatch)
}

func TestCheckNodeHealthCanceledOnRetryProbeSemDoesNotCountRetry(t *testing.T) {
	log.InitLogger("error")

	var attempts atomic.Int32
	firstDone := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		attempts.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		select {
		case firstDone <- struct{}{}:
		default:
		}
	}))
	defer srv.Close()

	tn := targetNodeFromServer(t, srv)
	tn.NodeKey = "no-retry-sem-cancel"
	beforeRetry := healthCheckCounterValue(t, tn.ChainId, tn.NodeKey, "retry")

	hc := NewNodeHealthChecker(2*time.Second, 30*time.Second)
	hc.retryInterval = 40 * time.Millisecond
	t.Cleanup(func() {
		for len(hc.probeSem) > 0 {
			<-hc.probeSem
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := hc.CheckNodeHealth(ctx, tn)
		errCh <- err
	}()

	select {
	case <-firstDone:
	case <-time.After(3 * time.Second):
		t.Fatal("first health check attempt never completed")
	}

	// Wait for attempt 1 to release its probeSem slot, then saturate probeSem
	// before the 40ms backoff finishes so attempt 2 blocks on probeSem.
	require.Eventually(t, func() bool {
		return len(hc.probeSem) == 0
	}, time.Second, time.Millisecond)
	for i := 0; i < cap(hc.probeSem); i++ {
		hc.probeSem <- struct{}{}
	}

	// Wait past the 40ms backoff so CheckNodeHealth is queued on probeSem.
	time.Sleep(80 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("CheckNodeHealth did not return promptly after cancel while queued for retry")
	}

	require.Equal(t, int32(1), attempts.Load())
	afterRetry := healthCheckCounterValue(t, tn.ChainId, tn.NodeKey, "retry")
	require.Equal(t, beforeRetry, afterRetry, "canceled wait on probeSem before attempt 2 must not increment retry counter")
}
