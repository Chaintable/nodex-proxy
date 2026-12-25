package lb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Chaintable/nodex-proxy/discovery"
	ejrpc "github.com/Chaintable/nodex-proxy/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lb/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lb/lbnode"
	"github.com/Chaintable/nodex-proxy/lb/selector/random"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/Chaintable/nodex-proxy/utils"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/stretchr/testify/require"
)

const workspaceTestRPC = `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`

func resetWorkspaceRequest(c *app.RequestContext, body []byte) {
	c.Request.Reset()
	c.Response.Reset()
	c.Request.Header.SetMethod(http.MethodPost)
	c.Request.SetRequestURI("/")
	c.Request.Header.SetHost("127.0.0.1")
	c.Request.Header.SetContentTypeBytes([]byte("application/json"))
	c.Request.SetBody(body)
}

func workspaceRequest(body []byte) *app.RequestContext {
	if body == nil {
		body = []byte(workspaceTestRPC)
	}
	c := app.NewContext(0)
	resetWorkspaceRequest(c, body)
	return c
}

func workspaceJSONServer(t *testing.T, body []byte) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestBorrowedRoutingSlots(t *testing.T) {
	var req protocol.Request
	var one ejrpc.SingleRequestSlot
	var block blockContextSlot
	for _, id := range []string{"0x234", "0x" + strings.Repeat("1a", 32), "latest"} {
		req.SetBodyString(`{"jsonrpc":"2.0","id":9,"method":"contractMultiCall","params":[[],{"type":"Equals","block_id":"` + id + `"}]}`)
		parse := func() *types.BlockContext {
			_, reqs, _, err := ejrpc.ParseRequestInto(&req, &one)
			if err != nil {
				t.Fatal(err)
			}
			return parseBlockContextInto(reqs, &block)
		}
		bc := parse()
		require.Equal(t, "Equals", bc.Type)
		switch id {
		case "0x234":
			require.EqualValues(t, 0x234, *bc.BlockId.BlockNumber)
		case "latest":
			require.Negative(t, *bc.BlockId.BlockNumber)
			require.Nil(t, bc.BlockId.BlockHash)
		default:
			require.Equal(t, common.HexToHash(id), *bc.BlockId.BlockHash)
			require.Nil(t, bc.BlockId.BlockNumber)
		}
		if !raceDetectorEnabled {
			require.Zero(t, testing.AllocsPerRun(200, func() { _ = parse() }), id)
		}
	}
	req.SetBodyString(`{"method":"m"}`)
	_, reqs, _, err := ejrpc.ParseRequestInto(&req, &one)
	require.NoError(t, err)
	require.Equal(t, &ejrpc.RequestObject{Method: "m"}, reqs[0], "optional fields from a previous request must not leak")
}

func TestWorkspaceOwnershipAndUnknownChain(t *testing.T) {
	ctx := context.Background()
	bal := NewLoadBalancer(ctx, types.DefaultConfig(), jsonrpc.NewHeightMap(), nil, nil, nil, nil, nil, nil)
	require.True(t, bal.canPoolWorkspace())
	orig := bal.NodeSelector
	bal.NodeSelector = random.New(utils.PickNodes, nil)
	require.False(t, bal.canPoolWorkspace())
	bal.NodeSelector = orig

	var captured []*types.RequestContext
	capture := func(c *app.RequestContext, rc *types.RequestContext) {
		captured = append(captured, rc)
		c.Response.SetBodyString("stopped")
	}
	originalPre := bal.preProcessorsHertz[0]
	bal.preProcessorsHertz[0] = capture
	require.False(t, bal.canPoolWorkspace(), "in-place preprocessor replacement")
	c := app.NewContext(0)
	call := func() {
		resetWorkspaceRequest(c, []byte(workspaceTestRPC))
		bal.ServeHTTP(ctx, c, "1")
	}
	call()
	require.True(t, captured[0].UnknownChain)
	bal.chainVersionRouter.Update("1", "v2")
	node, err := lbnode.New("version", "127.0.0.1", 8000, 1, discovery.NodeTypeState, lbnode.WithSource("native"))
	require.NoError(t, err)
	require.NoError(t, orig.UpsertNode(ctx, "1-v2", discovery.NodeTypeState, node))
	call()
	require.False(t, captured[1].UnknownChain)
	require.Equal(t, "1-v2", captured[1].ChainId)
	require.NotSame(t, captured[0], captured[1])
	require.Equal(t, "1", captured[0].ChainId)
	require.Equal(t, ejrpc.RPCMethod("eth_blockNumber"), captured[0].Method)
	require.NoError(t, orig.RemoveNode(ctx, "1-v2", discovery.NodeTypeState, node))
	call()
	require.False(t, captured[2].UnknownChain)

	bal.preProcessorsHertz[0] = originalPre
	require.True(t, bal.canPoolWorkspace())
	bal.postProcessorsHertz[0] = capture
	require.False(t, bal.canPoolWorkspace(), "in-place postprocessor replacement")
	call()
	require.Equal(t, "1-v2", captured[3].ChainId)
}

func TestKnownChainOnNoBackend(t *testing.T) {
	bal := NewLoadBalancer(t.Context(), types.DefaultConfig(), jsonrpc.NewHeightMap(), nil, nil, nil, nil, nil, nil)
	bal.chainVersionRouter.Update("42161", "v2")
	bal.HeightMap.SetHeight("10", new(hexutil.Big))
	bal.GatewayStrategy.UpdateGateway("56", discovery.Gateway{})
	require.NoError(t, bal.GatewayStrategy.AddMethodRoute("8453", "eth_call", discovery.MethodRoute{}))
	n, err := lbnode.New("retired", "127.0.0.1", 8545, 1, discovery.NodeTypeState)
	require.NoError(t, err)
	require.NoError(t, bal.NodeSelector.UpsertNode(t.Context(), "1", n.NodeType, n))
	require.NoError(t, bal.NodeSelector.RemoveNode(t.Context(), "1", n.NodeType, n))
	var got *types.RequestContext
	bal.postProcessorsHertz = types.PostProcessorProcessorsHertz{func(_ *app.RequestContext, rc *types.RequestContext) { got = rc }}
	for _, tc := range []struct {
		path, base, target string
		unknown            bool
	}{
		{"42161", "42161", "42161-v2", false},
		{"42161-v2", "42161", "42161-v2", false},
		{"42161-unconfigured", "42161", "42161-unconfigured", true},
		{"1", "1", "1", false},
		{"10", "10", "10", false},
		{"56", "56", "56", false},
		{"8453", "8453", "8453", false},
		{"999999", "999999", "999999", true},
	} {
		t.Run(tc.path, func(t *testing.T) {
			c := workspaceRequest(nil)
			got = nil
			bal.ServeHTTP(t.Context(), c, tc.path)
			require.Contains(t, string(c.Response.BodyBytes()), "no backends available")
			require.NotNil(t, got)
			require.Equal(t, tc.unknown, got.UnknownChain)
			require.Equal(t, tc.base, got.BaseChainId)
			require.Equal(t, tc.target, got.ChainId)
		})
	}
	bal.chainVersionRouter.Remove("42161")
	bal.ServeHTTP(t.Context(), workspaceRequest(nil), "42161-v2")
	require.True(t, got.UnknownChain, "removed override no longer identifies the target")
}

func TestDefaultPickerNoEscapingGetter(t *testing.T) {
	selector := random.New(utils.PickNodes, nil)
	rc := &types.RequestContext{ChainId: "1"}
	n, err := lbnode.New("one", "127.0.0.1", 8000, 1, discovery.NodeTypeState)
	require.NoError(t, err)
	n.SetState(lbnode.StateAvailable)
	require.NoError(t, selector.UpsertNode(context.Background(), "1", discovery.NodeTypeState, n))
	if !raceDetectorEnabled {
		require.Zero(t, testing.AllocsPerRun(200, func() {
			if !selector.HasChain("1") {
				t.Fatal("missing chain")
			}
			got, err := selector.GetNode(rc, "")
			if err != nil || got != n {
				t.Fatal("wrong node")
			}
		}))
	}
}

func TestCustomPickerCanRetainLazyGetters(t *testing.T) {
	srv := workspaceJSONServer(t, []byte(`{"jsonrpc":"2.0","result":1,"id":1}`))
	bal := NewLoadBalancer(t.Context(), types.DefaultConfig(), jsonrpc.NewHeightMap(), nil, nil, nil, nil, nil, nil)
	var captured []func() *types.BlockContext
	bal.NodeSelector = random.New(func(get func() *types.BlockContext, _ *hexutil.Big, _, state, _ []*lbnode.Node, _, _ bool) []*lbnode.Node {
		captured = append(captured, get)
		return state
	}, nil)
	require.False(t, bal.canPoolWorkspace())
	node := nodeFromTestServer(t, "custom", srv, discovery.NodeTypeState)
	node.SetState(lbnode.StateAvailable)
	require.NoError(t, bal.NodeSelector.UpsertNode(t.Context(), "1", discovery.NodeTypeState, node))

	// Reuse a single Hertz RequestContext with MaxKeepBodySize so the request body
	// buffer is recycled in place between requests.
	c := app.NewContext(0)
	c.Request.SetMaxKeepBodySize(64 << 10)
	c.Response.SetMaxKeepBodySize(64 << 10)
	for _, id := range []string{"0x1", "0x2"} {
		resetWorkspaceRequest(c, []byte(`{"jsonrpc":"2.0","method":"contractMultiCall","params":[[],{"type":"Equals","block_id":"`+id+`"}],"id":1}`))
		bal.ServeHTTP(t.Context(), c, "1")
		require.Equal(t, 200, c.Response.StatusCode())
	}
	require.Len(t, captured, 2)
	for i, get := range captured {
		bc := get()
		require.NotNil(t, bc)
		require.EqualValues(t, i+1, *bc.BlockId.BlockNumber)
	}
}

func TestInPlaceRandomReplacementDisablesWorkspacePooling(t *testing.T) {
	bal := NewLoadBalancer(t.Context(), types.DefaultConfig(), jsonrpc.NewHeightMap(), nil, nil, nil, nil, nil, nil)
	require.True(t, bal.canPoolWorkspace())

	r, ok := bal.NodeSelector.(*random.Random)
	require.True(t, ok)
	*r = *random.New(func(_ func() *types.BlockContext, _ *hexutil.Big, _, state, _ []*lbnode.Node, _, _ bool) []*lbnode.Node {
		return state
	}, nil)
	require.False(t, bal.canPoolWorkspace(), "in-place *random.Random overwrite must disable workspace pooling")
}

func TestKnownChainIncludesPendingHealthCheckAndMirrors(t *testing.T) {
	bal := NewLoadBalancer(t.Context(), types.DefaultConfig(), jsonrpc.NewHeightMap(), nil, nil, nil, nil, nil, nil)
	bal.nodeGens.Bump(nodeIdentity{chainId: "777777", nodeKey: "booting"})
	bal.MirrorMap.AddMirrorTarget("888888", "m1", &discovery.MirrorTarget{
		ChainId: "888888",
		AddrKey: "m1",
		Address: "127.0.0.1",
		Port:    8545,
	})

	var got *types.RequestContext
	bal.postProcessorsHertz = types.PostProcessorProcessorsHertz{func(_ *app.RequestContext, rc *types.RequestContext) { got = rc }}

	for _, tc := range []struct {
		chainID string
		unknown bool
	}{
		{"777777", false},
		{"888888", false},
		{"999999", true},
	} {
		got = nil
		bal.ServeHTTP(t.Context(), workspaceRequest(nil), tc.chainID)
		require.NotNil(t, got)
		require.Equal(t, tc.unknown, got.UnknownChain, tc.chainID)
	}

	bal.nodeGens.Forget(nodeIdentity{chainId: "777777", nodeKey: "booting"})
	bal.MirrorMap.DeleteChainMirrors("888888")
	for _, chainID := range []string{"777777", "888888"} {
		got = nil
		bal.ServeHTTP(t.Context(), workspaceRequest(nil), chainID)
		require.NotNil(t, got)
		require.True(t, got.UnknownChain, "%s should become unknown once forgotten/deleted", chainID)
	}
}

func TestServeHTTPPanicSkipsPostProcessors(t *testing.T) {
	bal := NewLoadBalancer(t.Context(), types.DefaultConfig(), jsonrpc.NewHeightMap(), nil, nil, nil, nil, nil, nil)
	postCalled := false
	bal.postProcessorsHertz = types.PostProcessorProcessorsHertz{
		func(_ *app.RequestContext, _ *types.RequestContext) {
			postCalled = true
		},
	}
	bal.NodeSelector = random.New(func(_ func() *types.BlockContext, _ *hexutil.Big, _, _, _ []*lbnode.Node, _, _ bool) []*lbnode.Node {
		panic("boom")
	}, nil)

	require.PanicsWithValue(t, "boom", func() {
		bal.ServeHTTP(t.Context(), workspaceRequest(nil), "1")
	})
	require.False(t, postCalled, "unhandled panic must not run post-processors")
}
