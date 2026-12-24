package random

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/Chaintable/nodex-proxy/discovery"
	"github.com/Chaintable/nodex-proxy/lb/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lb/lbnode"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/stretchr/testify/require"
)

func TempPickNodes(getBlockContext func() *types.BlockContext, blockHeight *hexutil.Big, archiveNodes []*lbnode.Node, stateNodes []*lbnode.Node, nativeNodes []*lbnode.Node, forceArchive bool, forceNative bool) []*lbnode.Node {
	return append(stateNodes, archiveNodes...)
}

func TestRandom_GetNode(t *testing.T) {
	type args struct {
		requestKey string
	}
	tempNode1_1, _ := lbnode.New("test_1", "192.168.8.2", 80, 1, discovery.NodeTypeArchive)
	tempNode1_2, _ := lbnode.New("test_2", "192.168.8.3", 80, 1, discovery.NodeTypeArchive)
	tempNodes1 := []*lbnode.Node{
		tempNode1_1,
		tempNode1_2,
	}

	tempNode2_1, _ := lbnode.New("test_1", "192.168.8.2", 80, 2, discovery.NodeTypeArchive)
	tempNode2_2, _ := lbnode.New("test_2", "192.168.8.3", 80, 1, discovery.NodeTypeArchive)
	tempNodes2 := []*lbnode.Node{
		tempNode2_1,
		tempNode2_2,
	}
	tests := []struct {
		name    string
		fields  []*lbnode.Node
		args    args
		want    *lbnode.Node
		wantErr bool
	}{
		{name: "Test1", fields: tempNodes1, args: args{requestKey: " Test1"}, want: tempNodes1[0], wantErr: false},
		{name: "Test2", fields: tempNodes2, args: args{requestKey: " Test2"}, want: tempNodes2[0], wantErr: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := New(TempPickNodes, nil)
			r.UpsertNode(context.TODO(), "0x1", 2, tt.fields[0])
			r.UpsertNode(context.TODO(), "0x1", 2, tt.fields[1])
			got, err := r.GetNode(&types.RequestContext{ChainId: "0x1"}, tt.args.requestKey)
			if (err != nil) != tt.wantErr {
				t.Errorf("Random.getNode() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) && !reflect.DeepEqual(got, tt.fields[1]) {
				t.Errorf("Random.getNode() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRandomGetNodeHonorsWeights(t *testing.T) {
	gs := jsonrpc.NewGatewayStrategy()
	gs.UpdateGateway("1", discovery.Gateway{Weights: []discovery.WeightInfo{
		{NodeKey: "zero", Weight: 0},
		{NodeKey: "one", Weight: 1},
		{NodeKey: "three", Weight: 3},
	}})
	r := New(TempPickNodes, gs)
	for _, key := range []string{"zero", "one", "three"} {
		node, err := lbnode.New(key, "10.0.0.1", 80, 100, discovery.NodeTypeState)
		require.NoError(t, err)
		node.SetState(1)
		require.NoError(t, r.UpsertNode(context.Background(), "1", discovery.NodeTypeState, node))
	}

	const rounds = 40000
	hits := map[string]int{}
	for range rounds {
		node, err := r.GetNode(&types.RequestContext{ChainId: "1", IsBatch: true}, "")
		require.NoError(t, err)
		hits[node.Key()]++
	}
	require.Zero(t, hits["zero"], "a zero-weight node must never be selected")
	require.InDelta(t, 0.25, float64(hits["one"])/rounds, 0.02)
	require.InDelta(t, 0.75, float64(hits["three"])/rounds, 0.02)
}

func TestRandomConcurrentReadWriteSnapshots(t *testing.T) {
	r := New(TempPickNodes, nil)
	ctx := context.Background()

	newNode := func(key, ip string, port int, role discovery.NodeType, source string) *lbnode.Node {
		node, err := lbnode.New(key, ip, port, 100, role, lbnode.WithSource(source))
		require.NoError(t, err)
		node.SetState(lbnode.StateAvailable)
		return node
	}

	// Seed initial nodes across all three pools.
	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("node-%d", i)
		require.NoError(t, r.UpsertNode(ctx, "1", discovery.NodeTypeState, newNode(key, "10.0.0.1", 8545+i, discovery.NodeTypeState, "official")))
		require.NoError(t, r.UpsertNode(ctx, "1", discovery.NodeTypeArchive, newNode(key, "10.0.1.1", 8545+i, discovery.NodeTypeArchive, "official")))
		require.NoError(t, r.UpsertNode(ctx, "1", discovery.NodeTypeState, newNode(key, "10.0.2.1", 8545+i, discovery.NodeTypeState, "native")))
	}

	const iterations = 250
	var wg sync.WaitGroup

	// Readers continuously inspect returned slices from all three getters.
	for readerIdx := 0; readerIdx < 4; readerIdx++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				if stateNodes, ok := r.GetStateNodes("1"); ok {
					for _, n := range stateNodes {
						_ = n.Key()
						_ = n.Addr()
					}
				}
				if archiveNodes, ok := r.GetArchiveNodes("1"); ok {
					for _, n := range archiveNodes {
						_ = n.Key()
						_ = n.Addr()
					}
				}
				if nativeNodes, ok := r.GetNativeNodes("1"); ok {
					for _, n := range nativeNodes {
						_ = n.Key()
						_ = n.Addr()
					}
				}
			}
		}()
	}

	// Writers continuously replace nodes in place (changed IP/Port triggers
	// nodes[i] = node in UpsertInto) and remove/re-add nodes across all pools.
	for writerIdx := 0; writerIdx < 3; writerIdx++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				key := fmt.Sprintf("node-%d", i%4)
				ip := fmt.Sprintf("10.%d.%d.%d", id, (i/250)%255, i%250+1)
				port := 9000 + (i % 100)

				stateNode := newNode(key, ip, port, discovery.NodeTypeState, "official")
				archiveNode := newNode(key, ip, port+100, discovery.NodeTypeArchive, "official")
				nativeNode := newNode(key, ip, port+200, discovery.NodeTypeState, "native")

				_ = r.UpsertNode(ctx, "1", discovery.NodeTypeState, stateNode)
				_ = r.UpsertNode(ctx, "1", discovery.NodeTypeArchive, archiveNode)
				_ = r.UpsertNode(ctx, "1", discovery.NodeTypeState, nativeNode)

				if i%3 == 0 {
					_ = r.RemoveNode(ctx, "1", discovery.NodeTypeState, stateNode)
					_ = r.RemoveNode(ctx, "1", discovery.NodeTypeArchive, archiveNode)
					_ = r.RemoveNode(ctx, "1", discovery.NodeTypeState, nativeNode)
				}
			}
		}(writerIdx)
	}

	wg.Wait()
}
