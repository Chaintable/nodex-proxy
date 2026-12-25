package usage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func init() {
	log.InitLogger("error")
}

type fakeProducer struct {
	mu        sync.Mutex
	batches   [][]Record
	writeErr  error
	writeCall chan struct{}
	writeWait chan struct{}
	closed    bool
}

func (p *fakeProducer) Write(ctx context.Context, records []Record) error {
	p.mu.Lock()
	copyOfRecords := append([]Record(nil), records...)
	p.batches = append(p.batches, copyOfRecords)
	err := p.writeErr
	wait := p.writeWait
	p.mu.Unlock()
	if p.writeCall != nil {
		select {
		case p.writeCall <- struct{}{}:
		default:
		}
	}
	if wait != nil {
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (p *fakeProducer) Close() error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	return nil
}

func (p *fakeProducer) snapshot() ([][]Record, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	batches := make([][]Record, len(p.batches))
	for i := range p.batches {
		batches[i] = append([]Record(nil), p.batches[i]...)
	}
	return batches, p.closed
}

func testCollector(producer Producer, interval time.Duration) *Collector {
	var nextID atomic.Int64
	return newCollector(producer, collectorOptions{
		interval:       interval,
		timeout:        time.Second,
		flushThreshold: aggregationFlushThreshold,
		now: func() time.Time {
			return time.UnixMilli(1783568373000)
		},
		newID: func() string {
			return "id-" + time.Unix(nextID.Add(1), 0).Format("05")
		},
	})
}

func TestCollectorAggregatesByClient(t *testing.T) {
	producer := &fakeProducer{}
	collector := testCollector(producer, time.Hour)
	t.Cleanup(func() { _ = collector.Close(context.Background()) })

	collector.Record("instance:1", 100*time.Millisecond)
	collector.Record("instance:1", 320*time.Millisecond)
	collector.Record("instance:1", 180*time.Millisecond)
	collector.Record("  ", 50*time.Millisecond)

	require.NoError(t, collector.flush(context.Background()))
	batches, _ := producer.snapshot()
	require.Len(t, batches, 1)
	require.Len(t, batches[0], 2)

	records := make(map[string]Record, len(batches[0]))
	for _, record := range batches[0] {
		records[record.ClientID] = record
		require.NotEmpty(t, record.ID)
		require.Equal(t, int64(1783568373000), record.Timestamp)
		require.Equal(t, ServiceLeafage, record.Service)
		require.Equal(t, ResourceTypeRead, record.ResourceType)
	}
	require.Equal(t, int64(50), records[UnknownClientID].Usage)
	require.Equal(t, int64(600), records["instance:1"].Usage)
}

func TestCollectorUsesAtLeastOneMillisecond(t *testing.T) {
	producer := &fakeProducer{}
	collector := testCollector(producer, time.Hour)
	t.Cleanup(func() { _ = collector.Close(context.Background()) })

	collector.Record("sub-millisecond", 600*time.Microsecond)
	collector.Record("zero", 0)
	require.NoError(t, collector.flush(context.Background()))

	batches, _ := producer.snapshot()
	require.Len(t, batches, 1)
	require.Len(t, batches[0], 2)
	for _, record := range batches[0] {
		require.Equal(t, int64(1), record.Usage)
	}
}

func TestCollectorDropsFailedSnapshot(t *testing.T) {
	producer := &fakeProducer{writeErr: errors.New("Kafka unavailable")}
	collector := testCollector(producer, time.Hour)
	t.Cleanup(func() { _ = collector.Close(context.Background()) })

	collector.Record("client", time.Second)
	require.Error(t, collector.flush(context.Background()))

	producer.mu.Lock()
	producer.writeErr = nil
	producer.mu.Unlock()
	require.NoError(t, collector.flush(context.Background()))
	batches, _ := producer.snapshot()
	require.Len(t, batches, 1, "a failed snapshot must be dropped instead of retained")
}

func TestCollectorPeriodicFlush(t *testing.T) {
	producer := &fakeProducer{writeCall: make(chan struct{}, 1)}
	collector := testCollector(producer, 10*time.Millisecond)
	t.Cleanup(func() { _ = collector.Close(context.Background()) })
	collector.Record("client", time.Second)

	select {
	case <-producer.writeCall:
	case <-time.After(time.Second):
		t.Fatal("usage was not flushed on schedule")
	}

	batches, _ := producer.snapshot()
	require.Len(t, batches, 1)
}

func TestCollectorCloseFlushesAndRejectsNewRecords(t *testing.T) {
	producer := &fakeProducer{}
	collector := testCollector(producer, time.Hour)
	collector.Record("client", time.Second)

	require.NoError(t, collector.Close(context.Background()))
	collector.Record("client", time.Second)
	require.NoError(t, collector.Close(context.Background()))

	batches, closed := producer.snapshot()
	require.True(t, closed)
	require.Len(t, batches, 1)
	require.Len(t, batches[0], 1)
}

func TestCollectorConcurrentRecord(t *testing.T) {
	producer := &fakeProducer{}
	collector := testCollector(producer, time.Hour)

	const requestCount = 1000
	var wg sync.WaitGroup
	for i := 0; i < requestCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			collector.Record("client", time.Millisecond)
		}()
	}
	wg.Wait()
	require.NoError(t, collector.Close(context.Background()))

	batches, _ := producer.snapshot()
	var total int64
	for _, batch := range batches {
		for _, record := range batch {
			total += record.Usage
		}
	}
	require.Equal(t, int64(requestCount), total)
}

func TestCollectorFlushesEarlyAtAggregationThreshold(t *testing.T) {
	releaseWrite := make(chan struct{})
	producer := &fakeProducer{
		writeCall: make(chan struct{}, 1),
		writeWait: releaseWrite,
	}
	collector := newCollector(producer, collectorOptions{
		interval:       time.Hour,
		timeout:        time.Second,
		flushThreshold: 2,
		now:            time.Now,
		newID:          func() string { return "id" },
	})
	collector.Record("a", time.Millisecond)
	collector.Record("b", time.Millisecond)

	select {
	case <-producer.writeCall:
	case <-time.After(time.Second):
		t.Fatal("usage was not flushed after reaching the aggregation threshold")
	}
	require.Equal(t, float64(2), testutil.ToFloat64(aggregationKeys),
		"an in-flight snapshot must remain included in the in-memory key count")

	// The first Kafka write is still blocked. New keys must accumulate in the
	// next snapshot and trigger another flush instead of being discarded.
	collector.Record("c", time.Millisecond)
	collector.Record("d", time.Millisecond)
	collector.Record("e", time.Millisecond)
	require.Equal(t, float64(5), testutil.ToFloat64(aggregationKeys))
	close(releaseWrite)

	select {
	case <-producer.writeCall:
	case <-time.After(time.Second):
		t.Fatal("usage accumulated during a Kafka write was not flushed")
	}

	require.NoError(t, collector.Close(context.Background()))
	require.Zero(t, testutil.ToFloat64(aggregationKeys))

	batches, _ := producer.snapshot()
	require.Len(t, batches, 2)
	var clients []string
	for _, batch := range batches {
		for _, record := range batch {
			clients = append(clients, record.ClientID)
		}
	}
	require.ElementsMatch(t, []string{"a", "b", "c", "d", "e"}, clients)
}

func TestCollectorReportsAggregationKeyCount(t *testing.T) {
	producer := &fakeProducer{}
	collector := testCollector(producer, time.Hour)
	t.Cleanup(func() { _ = collector.Close(context.Background()) })

	collector.Record("a", time.Millisecond)
	collector.Record("a", time.Millisecond)
	collector.Record("b", time.Millisecond)
	require.Equal(t, float64(2), testutil.ToFloat64(aggregationKeys))

	require.NoError(t, collector.flush(context.Background()))
	require.Zero(t, testutil.ToFloat64(aggregationKeys))
}

type blockingCloseProducer struct {
	release    chan struct{}
	closeCalls atomic.Int32
}

func (p *blockingCloseProducer) Write(context.Context, []Record) error { return nil }

func (p *blockingCloseProducer) Close() error {
	p.closeCalls.Add(1)
	<-p.release
	return nil
}

func TestCollectorCloseHonorsContext(t *testing.T) {
	producer := &blockingCloseProducer{release: make(chan struct{})}
	collector := testCollector(producer, time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	require.ErrorIs(t, collector.Close(ctx), context.DeadlineExceeded)
	close(producer.release)
	require.NoError(t, collector.Close(context.Background()))
	require.Equal(t, int32(1), producer.closeCalls.Load(), "producer.Close must be called at most once across retries")
}

func TestCollectorCloseRetryAfterTimeoutFlushesAndClosesProducer(t *testing.T) {
	t.Run("timeout while background flush blocks loopDone", func(t *testing.T) {
		releaseWrite := make(chan struct{})
		producer := &fakeProducer{
			writeCall: make(chan struct{}, 2),
			writeWait: releaseWrite,
		}
		collector := newCollector(producer, collectorOptions{
			interval:       time.Hour,
			timeout:        time.Second,
			flushThreshold: 1,
			now:            time.Now,
			newID:          func() string { return "id" },
		})

		// Trigger a background flush that blocks in producer.Write.
		collector.Record("first", 10*time.Millisecond)
		select {
		case <-producer.writeCall:
		case <-time.After(time.Second):
			t.Fatal("background flush did not start")
		}
		// Queue another record in c.active while flush #1 is blocked.
		collector.Record("second", 20*time.Millisecond)

		shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, collector.Close(shortCtx), context.DeadlineExceeded)

		_, closed := producer.snapshot()
		require.False(t, closed, "producer must not be closed while loop is still running")

		close(releaseWrite)
		require.NoError(t, collector.Close(context.Background()))

		batches, closed := producer.snapshot()
		require.True(t, closed)
		got := map[string]int64{}
		for _, batch := range batches {
			for _, rec := range batch {
				got[rec.ClientID] += rec.Usage
			}
		}
		require.Equal(t, map[string]int64{"first": 10, "second": 20}, got)
		require.Zero(t, testutil.ToFloat64(aggregationKeys))
	})

	t.Run("timeout during final Close write does not resend duplicate batch and preserves error", func(t *testing.T) {
		releaseWrite := make(chan struct{})
		producer := &fakeProducer{
			writeWait: releaseWrite,
		}
		collector := testCollector(producer, time.Hour)
		collector.Record("final-client", 35*time.Millisecond)

		shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, collector.Close(shortCtx), context.DeadlineExceeded)

		_, closed := producer.snapshot()
		require.False(t, closed, "producer must stay open when Close write timed out")

		close(releaseWrite)
		err := collector.Close(context.Background())
		require.ErrorIs(t, err, context.DeadlineExceeded, "sticky final write error must be preserved across Close retries")

		batches, closed := producer.snapshot()
		require.True(t, closed)
		require.Len(t, batches, 1, "timed-out final write must not be re-sent with duplicate record IDs")
		require.Zero(t, testutil.ToFloat64(aggregationKeys))
	})
}

func TestCollectorCapsActiveKeysDuringBlockedFlush(t *testing.T) {
	releaseWrite := make(chan struct{})
	producer := &fakeProducer{
		writeCall: make(chan struct{}, 2),
		writeWait: releaseWrite,
	}
	collector := newCollector(producer, collectorOptions{
		interval:       time.Hour,
		timeout:        time.Second,
		flushThreshold: 2,
		maxActiveKeys:  3,
		now:            time.Now,
		newID:          func() string { return "id" },
	})
	t.Cleanup(func() {
		select {
		case <-releaseWrite:
		default:
			close(releaseWrite)
		}
		_ = collector.Close(context.Background())
	})

	droppedRecordsBefore := testutil.ToFloat64(recordsTotal.WithLabelValues("dropped"))
	rejectedBefore := testutil.ToFloat64(rejectedRequestsTotal.WithLabelValues("active_key_limit"))

	// Trigger flush #1 and block in producer.Write.
	collector.Record("k1", 10*time.Millisecond)
	collector.Record("k2", 10*time.Millisecond)
	select {
	case <-producer.writeCall:
	case <-time.After(time.Second):
		t.Fatal("first flush did not start")
	}

	// Fill c.active up to maxActiveKeys while flush #1 is blocked.
	collector.Record("a", 10*time.Millisecond)
	collector.Record("b", 15*time.Millisecond)
	collector.Record("c", 20*time.Millisecond)

	// Existing active keys must continue accumulating exact duration at the cap.
	collector.Record("a", 25*time.Millisecond)
	collector.Record("b", 35*time.Millisecond)

	// Excess new keys must be dropped without growing c.active past maxActiveKeys.
	for i := range 5 {
		collector.Record(fmt.Sprintf("overflow-%d", i), 100*time.Millisecond)
	}

	collector.mu.Lock()
	activeLen := len(collector.active)
	collector.mu.Unlock()
	require.Equal(t, 3, activeLen)
	require.Equal(t, float64(5), testutil.ToFloat64(aggregationKeys))
	require.Equal(t, rejectedBefore+5, testutil.ToFloat64(rejectedRequestsTotal.WithLabelValues("active_key_limit")))
	require.Equal(t, droppedRecordsBefore, testutil.ToFloat64(recordsTotal.WithLabelValues("dropped")),
		"pre-aggregation rejections must not distort Kafka records_total")

	// Unblock flush #1 so flush #2 runs and swaps c.active.
	close(releaseWrite)
	select {
	case <-producer.writeCall:
	case <-time.After(time.Second):
		t.Fatal("second flush did not run after unblocking")
	}

	// After the swap, new keys are accepted again normally.
	collector.Record("after-flush", 42*time.Millisecond)
	require.NoError(t, collector.Close(context.Background()))
	require.Zero(t, testutil.ToFloat64(aggregationKeys))

	batches, _ := producer.snapshot()
	require.Len(t, batches, 3)

	got := map[string]int64{}
	for _, batch := range batches {
		for _, rec := range batch {
			got[rec.ClientID] += rec.Usage
		}
	}
	require.Equal(t, map[string]int64{
		"k1":          10,
		"k2":          10,
		"a":           35,
		"b":           50,
		"c":           20,
		"after-flush": 42,
	}, got)
}

func TestCollectorDropsOversizedClientID(t *testing.T) {
	producer := &fakeProducer{}
	collector := newCollector(producer, collectorOptions{
		interval:         time.Hour,
		timeout:          time.Second,
		flushThreshold:   100,
		maxActiveKeys:    100,
		maxClientIDBytes: 16,
		now:              time.Now,
		newID:            func() string { return "id" },
	})
	t.Cleanup(func() { _ = collector.Close(context.Background()) })

	droppedRecordsBefore := testutil.ToFloat64(recordsTotal.WithLabelValues("dropped"))
	rejectedBefore := testutil.ToFloat64(rejectedRequestsTotal.WithLabelValues("oversized_client_id"))

	exact := strings.Repeat("a", 16)
	paddedExact := "   " + strings.Repeat("b", 16) + "   "
	oversized := strings.Repeat("c", 17)
	huge := strings.Repeat("d", 1024)

	collector.Record(exact, 10*time.Millisecond)
	collector.Record(paddedExact, 20*time.Millisecond)
	collector.Record("   ", 5*time.Millisecond)
	collector.Record(oversized, 30*time.Millisecond)
	collector.Record(huge, 40*time.Millisecond)

	require.Equal(t, rejectedBefore+2, testutil.ToFloat64(rejectedRequestsTotal.WithLabelValues("oversized_client_id")))
	require.Equal(t, droppedRecordsBefore, testutil.ToFloat64(recordsTotal.WithLabelValues("dropped")),
		"oversized client ID rejections must not distort Kafka records_total")
	require.NoError(t, collector.flush(context.Background()))

	batches, _ := producer.snapshot()
	require.Len(t, batches, 1)
	got := map[string]int64{}
	for _, rec := range batches[0] {
		got[rec.ClientID] = rec.Usage
	}
	require.Equal(t, map[string]int64{
		exact:                   10,
		strings.Repeat("b", 16): 20,
		UnknownClientID:         5,
	}, got)
}

func TestCollectorDoesNotRetainPaddedKeyBuffers(t *testing.T) {
	producer := &fakeProducer{}
	collector := testCollector(producer, time.Hour)
	t.Cleanup(func() { _ = collector.Close(context.Background()) })

	makePaddedBuf := func(val string) ([]byte, string) {
		buf := bytes.Repeat([]byte(" "), 1<<20)
		copy(buf[len(buf)/2:], val)
		return buf, unsafe.String(unsafe.SliceData(buf), len(buf))
	}

	unknownBuf, paddedUnknown := makePaddedBuf(UnknownClientID)
	fooBuf, paddedFoo := makePaddedBuf("foo")
	barBuf := bytes.Repeat([]byte("x"), 1<<20)
	copy(barBuf[1024:], "bar")
	borrowedBar := unsafe.String(&barBuf[1024], 3)

	// 1. Insert padded "unknown" backed by a 1 MiB buffer.
	collector.Record(paddedUnknown, 10*time.Millisecond)

	// 2. Insert "foo", then update existing "foo" with padded "   foo   " backed by a 1 MiB buffer.
	collector.Record("foo", 15*time.Millisecond)
	collector.Record(paddedFoo, 25*time.Millisecond)

	// 3. Insert brand-new untrimmed "bar" sliced from a 1 MiB buffer, then update
	// existing "bar" via a substring of a second 1 MiB string so SwissTable key
	// replacement cannot pin the large backing string.
	collector.Record(borrowedBar, 30*time.Millisecond)
	bigBar := "bar" + strings.Repeat("x", 1<<20)
	collector.Record(bigBar[:3], 12*time.Millisecond)

	buffers := [][]byte{unknownBuf, fooBuf, barBuf}
	bigStart := uintptr(unsafe.Pointer(unsafe.StringData(bigBar)))
	bigEnd := bigStart + uintptr(len(bigBar))

	collector.mu.Lock()
	require.Len(t, collector.active, 3)
	for storedKey := range collector.active {
		keyPtr := uintptr(unsafe.Pointer(unsafe.StringData(storedKey)))
		for i, buf := range buffers {
			start := uintptr(unsafe.Pointer(unsafe.SliceData(buf)))
			end := start + uintptr(len(buf))
			require.False(t, keyPtr >= start && keyPtr < end,
				"stored map key %q must not point into large buffer %d", storedKey, i)
		}
		require.False(t, keyPtr >= bigStart && keyPtr < bigEnd,
			"stored map key %q must not point into bigBar backing string", storedKey)
	}
	require.Equal(t, 10*time.Millisecond, *collector.active[UnknownClientID])
	require.Equal(t, 40*time.Millisecond, *collector.active["foo"])
	require.Equal(t, 42*time.Millisecond, *collector.active["bar"])
	collector.mu.Unlock()

	require.NoError(t, collector.flush(context.Background()))
	batches, _ := producer.snapshot()
	require.Len(t, batches, 1)
	foundBar := false
	for _, rec := range batches[0] {
		if rec.ClientID == "bar" {
			foundBar = true
			recPtr := uintptr(unsafe.Pointer(unsafe.StringData(rec.ClientID)))
			require.False(t, recPtr >= bigStart && recPtr < bigEnd,
				"flushed ClientID must not alias the 1 MiB backing string")
			require.Equal(t, int64(42), rec.Usage)
		}
	}
	require.True(t, foundBar)
}
