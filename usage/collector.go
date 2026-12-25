package usage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/google/uuid"
)

const (
	aggregationFlushThreshold = 10_000
	maxActiveAggregationKeys  = 65_536
	maxClientIDBytes          = 512
	flushTimeout              = 5 * time.Second
)

// Producer writes aggregated records to the configured destination.
type Producer interface {
	Write(context.Context, []Record) error
	Close() error
}

type collectorOptions struct {
	interval         time.Duration
	timeout          time.Duration
	flushThreshold   int
	maxActiveKeys    int
	maxClientIDBytes int
	now              func() time.Time
	newID            func() string
}

// Collector accumulates leafage read duration by client ID. A snapshot is
// swapped out before every Kafka write, so a slow producer never blocks RPC
// request accounting.
type Collector struct {
	producer Producer
	options  collectorOptions

	mu       sync.Mutex
	active   map[string]*time.Duration
	closed   bool
	stop     chan struct{}
	flushNow chan struct{}
	loopDone chan struct{}

	closeMu          sync.Mutex
	stopOnce         sync.Once
	finalFlushed     bool
	finalWriteErr    error
	producerCloseCh  chan error
	producerClosed   bool
	producerCloseErr error
}

// NewCollector starts a usage collector with the configured report interval.
func NewCollector(producer Producer, reportInterval time.Duration) *Collector {
	return newCollector(producer, collectorOptions{
		interval:         reportInterval,
		timeout:          flushTimeout,
		flushThreshold:   aggregationFlushThreshold,
		maxActiveKeys:    maxActiveAggregationKeys,
		maxClientIDBytes: maxClientIDBytes,
		now:              time.Now,
		newID:            uuid.NewString,
	})
}

func newCollector(producer Producer, options collectorOptions) *Collector {
	if producer == nil {
		panic("usage: nil producer")
	}
	if options.interval <= 0 {
		panic("usage: report interval must be positive")
	}
	if options.timeout <= 0 {
		options.timeout = flushTimeout
	}
	if options.flushThreshold <= 0 {
		options.flushThreshold = aggregationFlushThreshold
	}
	if options.maxActiveKeys <= 0 {
		options.maxActiveKeys = maxActiveAggregationKeys
	}
	if options.maxClientIDBytes <= 0 {
		options.maxClientIDBytes = maxClientIDBytes
	}
	if options.now == nil {
		options.now = time.Now
	}
	if options.newID == nil {
		options.newID = uuid.NewString
	}

	c := &Collector{
		producer: producer,
		options:  options,
		active:   make(map[string]*time.Duration),
		stop:     make(chan struct{}),
		flushNow: make(chan struct{}, 1),
		loopDone: make(chan struct{}),
	}
	go c.run()
	return c
}

// Record adds one completed RPC request to the current aggregation window.
func (c *Collector) Record(clientID string, duration time.Duration) {
	if duration < 0 {
		return
	}
	clientID = strings.TrimSpace(clientID)
	if clientID == "" || clientID == UnknownClientID {
		clientID = UnknownClientID
	} else if len(clientID) > c.options.maxClientIDBytes {
		rejectedRequestsTotal.WithLabelValues("oversized_client_id").Inc()
		return
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	if accumulated, ok := c.active[clientID]; ok {
		*accumulated += duration
		c.mu.Unlock()
		return
	}
	if len(c.active) >= c.options.maxActiveKeys {
		c.mu.Unlock()
		rejectedRequestsTotal.WithLabelValues("active_key_limit").Inc()
		return
	}
	if clientID != UnknownClientID {
		// Clone brand-new keys so c.active never retains backing memory from a
		// larger header buffer. Updates mutate *time.Duration in place without
		// rewriting the map key slot.
		clientID = strings.Clone(clientID)
	}
	accumulated := new(time.Duration)
	*accumulated = duration
	c.active[clientID] = accumulated
	keyCount := len(c.active)
	aggregationKeys.Inc()
	shouldFlush := keyCount >= c.options.flushThreshold
	c.mu.Unlock()

	if shouldFlush {
		select {
		case c.flushNow <- struct{}{}:
		default:
		}
	}
}

func (c *Collector) run() {
	defer close(c.loopDone)
	ticker := time.NewTicker(c.options.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), c.options.timeout)
			_ = c.flush(ctx)
			cancel()
		case <-c.flushNow:
			ctx, cancel := context.WithTimeout(context.Background(), c.options.timeout)
			_ = c.flush(ctx)
			cancel()
		case <-c.stop:
			return
		}
	}
}

func (c *Collector) snapshot(closeCollector bool) map[string]*time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if closeCollector {
		c.closed = true
	}
	if len(c.active) == 0 {
		return nil
	}
	snapshot := c.active
	c.active = make(map[string]*time.Duration)
	return snapshot
}

func (c *Collector) flush(ctx context.Context) error {
	return c.writeSnapshot(ctx, c.snapshot(false))
}

func (c *Collector) writeSnapshot(ctx context.Context, snapshot map[string]*time.Duration) error {
	if len(snapshot) == 0 {
		return nil
	}

	timestamp := c.options.now().UnixMilli()
	records := make([]Record, 0, len(snapshot))
	for clientID, duration := range snapshot {
		usage := duration.Milliseconds()
		if usage < 1 {
			usage = 1
		}
		records = append(records, Record{
			ID:           c.options.newID(),
			ClientID:     clientID,
			Service:      ServiceLeafage,
			ResourceType: ResourceTypeRead,
			Usage:        usage,
			Timestamp:    timestamp,
		})
	}

	err := c.producer.Write(ctx, records)
	aggregationKeys.Sub(float64(len(snapshot)))
	if err != nil {
		flushTotal.WithLabelValues("failed").Inc()
		recordsTotal.WithLabelValues("dropped").Add(float64(len(records)))
		log.Error("failed to publish usage records; dropping batch", err,
			log.Any("record_count", len(records)))
		return err
	}

	flushTotal.WithLabelValues("success").Inc()
	recordsTotal.WithLabelValues("sent").Add(float64(len(records)))
	return nil
}

// Close stops periodic flushing, writes the final snapshot at most once, and
// closes the producer. Records may be lost if ctx expires during the final
// write or Kafka is unavailable, as usage delivery is intentionally best-effort;
// retrying Close after an earlier timeout finishes any remaining shutdown work
// without re-sending an already attempted batch with duplicate record IDs.
func (c *Collector) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.closeMu.Lock()
	defer c.closeMu.Unlock()

	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.stopOnce.Do(func() {
		close(c.stop)
	})

	select {
	case <-c.loopDone:
	case <-ctx.Done():
		return ctx.Err()
	}

	if !c.finalFlushed {
		if err := ctx.Err(); err != nil {
			return err
		}
		snapshot := c.snapshot(true)
		c.finalFlushed = true
		c.finalWriteErr = c.writeSnapshot(ctx, snapshot)
		if c.finalWriteErr != nil && ctx.Err() != nil {
			return c.finalWriteErr
		}
	}

	closeErr := c.closeProducer(ctx)
	return errors.Join(c.finalWriteErr, closeErr)
}

func (c *Collector) closeProducer(ctx context.Context) error {
	if c.producerClosed {
		return c.producerCloseErr
	}
	if c.producerCloseCh == nil {
		ch := make(chan error, 1)
		c.producerCloseCh = ch
		go func() {
			ch <- c.producer.Close()
		}()
	}

	select {
	case err := <-c.producerCloseCh:
		c.producerClosed = true
		c.producerCloseErr = err
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
