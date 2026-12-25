package utils

import (
	"math"
	"math/big"
	"testing"

	"github.com/Chaintable/nodex-proxy/lb/lbnode"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/stretchr/testify/require"
)

func TestPickNodesHeightBoundaries(t *testing.T) {
	state, archive := []*lbnode.Node{{}}, []*lbnode.Node{{}}
	state[0].SetState(lbnode.StateAvailable)
	archive[0].SetState(lbnode.StateAvailable)
	number := rpc.BlockNumber(0)
	bc := &types.BlockContext{Type: "Equals", BlockId: &rpc.BlockNumberOrHash{BlockNumber: &number}}
	get := func() *types.BlockContext { return bc }
	pick := func(height *big.Int) *lbnode.Node {
		return PickNodes(get, (*hexutil.Big)(height), archive, state, nil, false, false)[0]
	}
	for _, test := range []struct {
		height *big.Int
		n      rpc.BlockNumber
		want   *lbnode.Node
	}{
		{nil, 1, archive[0]},
		{nil, rpc.LatestBlockNumber, state[0]},
		{nil, rpc.PendingBlockNumber, state[0]},
		{big.NewInt(100), 35, archive[0]},
		{big.NewInt(100), 36, state[0]},
		{big.NewInt(100), 37, state[0]},
		{big.NewInt(0), -64, state[0]},
		{big.NewInt(0), -65, archive[0]},
		{big.NewInt(math.MinInt64), math.MinInt64, state[0]},
		{new(big.Int).Lsh(big.NewInt(1), 63), math.MaxInt64, state[0]},
		{new(big.Int).Lsh(big.NewInt(1), 128), math.MaxInt64, archive[0]},
	} {
		number = test.n
		require.Same(t, test.want, pick(test.height), "height=%v block=%d", test.height, test.n)
	}
	number = 36
	height := big.NewInt(100)
	require.Zero(t, testing.AllocsPerRun(100, func() { _ = pick(height) }))
}
