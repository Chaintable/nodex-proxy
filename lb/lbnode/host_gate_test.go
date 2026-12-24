package lbnode

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Chaintable/nodex-proxy/discovery"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/client"
	errs "github.com/cloudwego/hertz/pkg/common/errors"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/stretchr/testify/require"
)

func TestHasMissingPort(t *testing.T) {
	cases := []struct {
		name string
		host string
		want bool
	}{
		{name: "ipv4 without port", host: "127.0.0.1", want: true},
		{name: "ipv4 with port", host: "127.0.0.1:8545", want: false},
		{name: "hostname without port", host: "rpc.example.com", want: true},
		{name: "hostname with port", host: "rpc.example.com:8545", want: false},
		{name: "ipv6 without port", host: "[::1]", want: true},
		{name: "ipv6 with port", host: "[::1]:8545", want: false},
		{name: "empty", host: "", want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, hasMissingPort(tc.host))
		})
	}
}

func newTestNodeForServer(t *testing.T, key string, srv *httptest.Server) *Node {
	t.Helper()
	host, portStr, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(portStr)
	require.NoError(t, err)

	node, err := New(key, host, port, 100, discovery.NodeTypeState)
	require.NoError(t, err)
	return node
}

func TestHostConcurrencyGateHandoffNoSpurious502(t *testing.T) {
	t.Cleanup(func() {
		require.NoError(t, InitSharedClient(DefaultClientOptions()...))
	})

	require.NoError(t, InitSharedClient(
		client.WithMaxConnsPerHost(1),
		client.WithMaxConnWaitTimeout(200*time.Millisecond),
		client.WithDialTimeout(3*time.Second),
		client.WithKeepAlive(true),
	))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`))
	}))
	defer srv.Close()

	node := newTestNodeForServer(t, "gate-handoff", srv)

	const iterations = 80
	for iter := 0; iter < iterations; iter++ {
		var wg sync.WaitGroup
		statuses := make([]int, 2)
		bodies := make([]string, 2)

		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				c := app.NewContext(0)
				c.Request.SetRequestURI("http://proxy.local/1")
				c.Request.Header.SetMethod(consts.MethodPost)
				c.Request.Header.SetContentTypeBytes([]byte("application/json"))
				c.Request.SetBody([]byte(`{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":1}`))
				node.ReverseProxy.ServeHTTP(context.Background(), c)
				statuses[idx] = c.Response.StatusCode()
				bodies[idx] = string(c.Response.Body())
			}(i)
		}
		wg.Wait()

		for i, status := range statuses {
			require.Equalf(t, consts.StatusOK, status, "iteration %d worker %d got unexpected status (body=%q)", iter, i, bodies[i])
			require.Equal(t, `{"jsonrpc":"2.0","id":1,"result":"0x1"}`, bodies[i])
		}
	}
}

func TestHostConcurrencyGateExhaustionReturns502(t *testing.T) {
	t.Cleanup(func() {
		require.NoError(t, InitSharedClient(DefaultClientOptions()...))
	})

	require.NoError(t, InitSharedClient(
		client.WithMaxConnsPerHost(1),
		client.WithMaxConnWaitTimeout(40*time.Millisecond),
		client.WithDialTimeout(3*time.Second),
		client.WithKeepAlive(true),
	))

	entered := make(chan struct{}, 1)
	var firstDone atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case entered <- struct{}{}:
		default:
		}
		time.Sleep(200 * time.Millisecond)
		firstDone.Store(true)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`))
	}))
	defer srv.Close()

	node := newTestNodeForServer(t, "gate-exhaustion", srv)

	firstStatus := make(chan int, 1)
	go func() {
		c := app.NewContext(0)
		c.Request.SetRequestURI("http://proxy.local/1")
		c.Request.Header.SetMethod(consts.MethodPost)
		c.Request.SetBody([]byte(`{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":1}`))
		node.ReverseProxy.ServeHTTP(context.Background(), c)
		firstStatus <- c.Response.StatusCode()
	}()

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first request never reached upstream")
	}

	start := time.Now()
	c2 := app.NewContext(0)
	c2.Request.SetRequestURI("http://proxy.local/1")
	c2.Request.Header.SetMethod(consts.MethodPost)
	c2.Request.SetBody([]byte(`{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":2}`))
	node.ReverseProxy.ServeHTTP(context.Background(), c2)
	elapsed := time.Since(start)

	require.Equal(t, consts.StatusBadGateway, c2.Response.StatusCode())
	require.False(t, firstDone.Load(), "second request should time out at the gate before the 200ms upstream finishes")
	require.Less(t, elapsed, 180*time.Millisecond, "gate wait timeout should fire promptly around 40ms")

	select {
	case status := <-firstStatus:
		require.Equal(t, consts.StatusOK, status)
	case <-time.After(3 * time.Second):
		t.Fatal("first request did not finish")
	}
}

func TestHostConcurrencyGateReclaimsRetiredHosts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	cli, err := client.NewClient(
		client.WithMaxConnsPerHost(2),
		client.WithMaxConnWaitTimeout(100*time.Millisecond),
		client.WithKeepAlive(true),
	)
	require.NoError(t, err)
	gate := attachHostConcurrencyGate(cli)
	require.NotNil(t, gate)

	for i := 0; i < 5; i++ {
		req := protocol.AcquireRequest()
		resp := protocol.AcquireResponse()
		req.SetRequestURI(srv.URL + "/1")
		req.Header.SetMethod(consts.MethodPost)
		req.SetBodyString(`{"id":1}`)

		err := cli.Do(context.Background(), req, resp)
		require.NoError(t, err)
		require.Equal(t, consts.StatusOK, resp.StatusCode())

		protocol.ReleaseRequest(req)
		protocol.ReleaseResponse(resp)
	}

	require.Equal(t, 0, gate.hostCount(), "host gate entry must be reclaimed once all requests finish")
}

func TestHostConcurrencyGateHoldsPermitForStreamedResponse(t *testing.T) {
	releaseStream := make(chan struct{})
	var closeOnce sync.Once
	stopStream := func() { closeOnce.Do(func() { close(releaseStream) }) }
	t.Cleanup(stopStream)

	var activeConns atomic.Int32
	var maxActiveConns atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := activeConns.Add(1)
		defer activeConns.Add(-1)
		for {
			prev := maxActiveConns.Load()
			if cur <= prev || maxActiveConns.CompareAndSwap(prev, cur) {
				break
			}
		}

		if r.URL.Path == "/stream" {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("data: first\n\n"))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-releaseStream:
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	cli, err := client.NewClient(
		client.WithMaxConnsPerHost(1),
		client.WithMaxConnWaitTimeout(40*time.Millisecond),
		client.WithKeepAlive(true),
	)
	require.NoError(t, err)
	gate := attachHostConcurrencyGate(cli)
	require.NotNil(t, gate)

	// 1. Open unknown-length text/event-stream response.
	req1 := protocol.AcquireRequest()
	resp1 := protocol.AcquireResponse()
	defer protocol.ReleaseRequest(req1)
	defer protocol.ReleaseResponse(resp1)
	// Registered after ReleaseResponse so LIFO defer unblocks the stream before
	// Hertz drains/closes resp1 on any earlier assertion failure.
	defer stopStream()
	req1.SetRequestURI(srv.URL + "/stream")
	req1.Header.SetMethod(consts.MethodGet)

	require.NoError(t, cli.Do(context.Background(), req1, resp1))
	require.Equal(t, consts.StatusOK, resp1.StatusCode())
	require.True(t, resp1.IsBodyStream(), "unknown-length text/event-stream should be streamed by Hertz")
	require.Equal(t, 1, gate.hostCount(), "host gate entry must stay referenced while stream is open")

	// Read first event line so we confirm data arrived while stream stays open.
	line, err := bufio.NewReader(resp1.BodyStream()).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "data: first\n", line)

	// 2. While stream is open, a second concurrent request to the same host must hit ErrNoFreeConns.
	req2 := protocol.AcquireRequest()
	resp2 := protocol.AcquireResponse()
	defer protocol.ReleaseRequest(req2)
	defer protocol.ReleaseResponse(resp2)
	req2.SetRequestURI(srv.URL + "/normal")
	req2.Header.SetMethod(consts.MethodGet)

	err = cli.Do(context.Background(), req2, resp2)
	require.ErrorIs(t, err, errs.ErrNoFreeConns, "open streamed response must continue holding the host permit")
	require.Equal(t, int32(1), maxActiveConns.Load(), "second request must not open a second concurrent socket")

	// 3. Close the stream and verify permit + gate entry are released.
	stopStream()
	_, _ = io.Copy(io.Discard, resp1.BodyStream())
	require.NoError(t, resp1.CloseBodyStream())
	require.Equal(t, 0, gate.hostCount(), "gate entry must be reclaimed after stream closes")

	// 4. Subsequent request succeeds and also reclaims the gate entry.
	req3 := protocol.AcquireRequest()
	resp3 := protocol.AcquireResponse()
	defer protocol.ReleaseRequest(req3)
	defer protocol.ReleaseResponse(resp3)
	req3.SetRequestURI(srv.URL + "/normal")
	req3.Header.SetMethod(consts.MethodGet)

	require.NoError(t, cli.Do(context.Background(), req3, resp3))
	require.Equal(t, consts.StatusOK, resp3.StatusCode())
	require.Equal(t, `{"ok":true}`, string(resp3.Body()))
	require.Equal(t, 0, gate.hostCount())
}
