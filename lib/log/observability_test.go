package log

import (
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestObserveLazySamplingFormatAndCallerSkip(t *testing.T) {
	orig := observabilityLogger
	t.Cleanup(func() { observabilityLogger = orig })

	t.Run("matches Observe format and caller skip", func(t *testing.T) {
		core, recorded := observer.New(zapcore.InfoLevel)
		observabilityLogger = zap.New(core, zap.AddCaller(), zap.AddCallerSkip(1))

		attrs := []attribute.KeyValue{
			attribute.String("Method", "eth_call"),
			attribute.Int("RequestBodySize", 128),
		}
		Observe("observability log", attrs...)
		ObserveLazy("observability log", func() []attribute.KeyValue {
			return attrs
		})

		entries := recorded.All()
		require.Len(t, entries, 2)
		require.Equal(t, entries[0].Message, entries[1].Message)
		require.Equal(t, entries[0].Level, entries[1].Level)
		require.Equal(t, entries[0].Context, entries[1].Context)
		require.Len(t, entries[1].Context, 1)
		require.Equal(t, "Attributes", entries[1].Context[0].Key)

		require.True(t, entries[0].Caller.Defined)
		require.True(t, entries[1].Caller.Defined)
		require.Equal(t, "observability_test.go", filepath.Base(entries[0].Caller.File))
		require.Equal(t, "observability_test.go", filepath.Base(entries[1].Caller.File))
	})

	t.Run("invokes build only for sampled-in entries", func(t *testing.T) {
		core, recorded := observer.New(zapcore.InfoLevel)
		observabilityLogger = zap.New(
			zapcore.NewSamplerWithOptions(core, time.Hour, 5, 10),
			zap.AddCaller(),
			zap.AddCallerSkip(1),
		)

		buildCalls := 0
		for i := range 55 {
			ObserveLazy("observability log", func() []attribute.KeyValue {
				buildCalls++
				return []attribute.KeyValue{
					attribute.Int("seq", i),
					attribute.String("Method", "eth_call"),
				}
			})
		}

		// Sampler accepts first 5 calls (0..4) and every 10th of the next 50 (14, 24, 34, 44, 54).
		require.Equal(t, 10, buildCalls)
		entries := recorded.All()
		require.Len(t, entries, 10)

		expectedSeqs := []int{0, 1, 2, 3, 4, 14, 24, 34, 44, 54}
		for idx, ent := range entries {
			require.Equal(t, "observability log", ent.Message)
			require.Equal(t, zapcore.InfoLevel, ent.Level)
			require.True(t, ent.Caller.Defined)
			require.Equal(t, "observability_test.go", filepath.Base(ent.Caller.File))

			expectedField := zap.Any("Attributes", attribute.NewSet(
				attribute.Int("seq", expectedSeqs[idx]),
				attribute.String("Method", "eth_call"),
			).MarshalLog())
			require.Equal(t, []zap.Field{expectedField}, ent.Context)
		}
	})
}

func newSampledDiscardLogger(first, thereafter int) *zap.Logger {
	core := zapcore.NewCore(
		zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()),
		zapcore.AddSync(io.Discard),
		zapcore.InfoLevel,
	)
	return zap.New(
		zapcore.NewSamplerWithOptions(core, time.Hour, first, thereafter),
		zap.AddCaller(),
		zap.AddCallerSkip(1),
	)
}

func TestObserveLazySampledOutZeroAllocs(t *testing.T) {
	orig := observabilityLogger
	t.Cleanup(func() { observabilityLogger = orig })

	observabilityLogger = newSampledDiscardLogger(1, 1<<30)

	buildCalls := 0
	attrMethod := "eth_call"
	call := func() {
		ObserveLazy("observability log", func() []attribute.KeyValue {
			buildCalls++
			return []attribute.KeyValue{attribute.String("Method", attrMethod)}
		})
	}
	// Prime the sampler so subsequent calls are sampled out.
	call()
	require.Equal(t, 1, buildCalls)

	allocs := testing.AllocsPerRun(100, call)
	require.Equal(t, 1, buildCalls)
	require.Zero(t, allocs, "sampled-out ObserveLazy must not allocate")
}

func BenchmarkObserveLazySampledOut(b *testing.B) {
	orig := observabilityLogger
	b.Cleanup(func() { observabilityLogger = orig })

	observabilityLogger = newSampledDiscardLogger(1, 1<<30)

	method := "eth_call"
	ObserveLazy("observability log", func() []attribute.KeyValue {
		return []attribute.KeyValue{attribute.String("Method", method)}
	})

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ObserveLazy("observability log", func() []attribute.KeyValue {
			return []attribute.KeyValue{attribute.String("Method", method)}
		})
	}
}
