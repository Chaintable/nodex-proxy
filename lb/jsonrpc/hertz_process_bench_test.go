package jsonrpc

import (
	"strings"
	"testing"
	"time"

	"github.com/Chaintable/nodex-proxy/lb/jsonrpc/metrics"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/cloudwego/hertz/pkg/app"
)

func BenchmarkUpdatePostProcessorMetricsHertz(b *testing.B) {
	for _, tc := range []struct {
		name  string
		batch bool
		host  types.ProcessorHost
	}{
		{"single", false, "bench.local"},
		{"batch", true, "bench.local"},
		// Oversized hosts are folded to cached "other" at the processor boundary.
		{"folded_oversized_host", false, types.ProcessorHost(strings.Repeat("h", 1100))},
	} {
		batch := tc.batch
		b.Run(tc.name, func(b *testing.B) {
			c := app.NewContext(0)
			c.Response.SetStatusCode(200)
			c.Response.SetBody([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1234"}`))
			p := &types.RequestContext{
				Host: tc.host, Target: "native", BaseChainId: "1", ChainId: "1-v1", ChainUUID: "v1",
				Method: "contractMultiCall", IsBatch: batch, RequestBodySize: 40000, Start: time.Now(),
			}
			update := updatePostProcessorMetricsHertz()
			update(c, p)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				update(c, p)
			}
		})
	}

	// Direct uncached fallback benchmark: >1024B total label length bypasses the
	// handle cache in lb/jsonrpc/metrics/bound.go without polluting global caches.
	b.Run("uncached_fallback", func(b *testing.B) {
		m := metrics.NewCommonLabelMetrics(types.ProcessorHost(strings.Repeat("h", 1100)), "native", "1", "v1")
		record := func() {
			bound := m.ForMethod("contractMultiCall")
			bound.IncrTotalJRPCRequest()
			bound.IncrHTTPStatusCode(200)
			bound.ObCallsTime(time.Millisecond)
			bound.IncrCallsFinished()
			bound.ObRequestPayloadSizes(40000)
			bound.ObResponsePayloadSizes(42)
		}
		record()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			record()
		}
	})
}
