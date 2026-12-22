package lbnode

import (
	"bytes"
	"context"
	"io"
	"sync"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client"
	errs "github.com/cloudwego/hertz/pkg/common/errors"
	"github.com/cloudwego/hertz/pkg/protocol"
)

// attachHostConcurrencyGate enforces per-host connection concurrency outside
// Hertz's HostClient.wantConnQueue.
//
// In Hertz v0.10.5, HostClient.acquireConn releases connsLock after observing a
// full pool and only registers the waiter in a separate lock acquisition
// (queueForIdle); a connection returned in that window does not wake the waiter
// and can cause a spurious wait timeout (HTTP 502) while an idle connection sits
// in the pool. In addition, releaseConn stops scanning waiters on the first
// timed-out entry if tryDeliver loses a race.
//
// By gating concurrent HostClient.Do calls per host with a Go channel semaphore
// (capacity == maxConns) and setting the underlying HostClient MaxConnsPerHost
// to 0, at most maxConns connections can ever be active or dialing per host and
// HostClient never enters its racy wantConnQueue.
func attachHostConcurrencyGate(c *client.Client) *hostConcurrencyGate {
	if c == nil {
		return nil
	}
	opts := c.GetOptions()
	if opts == nil || opts.MaxConnsPerHost <= 0 {
		return nil
	}
	maxConns := opts.MaxConnsPerHost
	waitTimeout := opts.MaxConnWaitTimeout
	// Disable HostClient's internal cap before any HostClient is instantiated;
	// the gate middleware strictly bounds in-flight Do calls per host to maxConns.
	opts.MaxConnsPerHost = 0

	gate := &hostConcurrencyGate{
		maxConns:    maxConns,
		waitTimeout: waitTimeout,
		hosts:       make(map[hostGateKey]*hostGateEntry),
	}
	c.Use(gate.middleware)
	return gate
}

type hostGateKey struct {
	addr  string
	isTLS bool
}

type hostGateEntry struct {
	sem  chan struct{}
	refs int
}

type hostConcurrencyGate struct {
	maxConns    int
	waitTimeout time.Duration
	mu          sync.Mutex
	hosts       map[hostGateKey]*hostGateEntry
}

var waitTimerPool = sync.Pool{
	New: func() any {
		t := time.NewTimer(time.Hour)
		t.Stop()
		return t
	},
}

func acquireWaitTimer(d time.Duration) *time.Timer {
	t := waitTimerPool.Get().(*time.Timer)
	t.Reset(d)
	return t
}

func releaseWaitTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	waitTimerPool.Put(t)
}

func hostKeyFor(req *protocol.Request) hostGateKey {
	uri := req.URI()
	isTLS := bytes.EqualFold(uri.Scheme(), []byte("https"))
	host := string(uri.Host())
	if hasMissingPort(host) {
		if isTLS {
			host += ":443"
		} else {
			host += ":80"
		}
	}
	return hostGateKey{addr: host, isTLS: isTLS}
}

func (g *hostConcurrencyGate) acquireEntry(key hostGateKey) *hostGateEntry {
	g.mu.Lock()
	entry, ok := g.hosts[key]
	if !ok {
		entry = &hostGateEntry{sem: make(chan struct{}, g.maxConns)}
		g.hosts[key] = entry
	}
	entry.refs++
	g.mu.Unlock()
	return entry
}

func (g *hostConcurrencyGate) releaseEntry(key hostGateKey, entry *hostGateEntry) {
	g.mu.Lock()
	entry.refs--
	if entry.refs == 0 && g.hosts[key] == entry {
		delete(g.hosts, key)
	}
	g.mu.Unlock()
}

func (g *hostConcurrencyGate) hostCount() int {
	g.mu.Lock()
	n := len(g.hosts)
	g.mu.Unlock()
	return n
}

func hasMissingPort(host string) bool {
	if host == "" {
		return false
	}
	lastColon := -1
	lastBracket := -1
	for i := 0; i < len(host); i++ {
		switch host[i] {
		case ':':
			lastColon = i
		case ']':
			lastBracket = i
		}
	}
	return lastColon <= lastBracket
}

// permitReleaseStream holds a host concurrency permit for the lifetime of a
// streamed upstream response (e.g. unknown-length text/event-stream) so the
// gate only releases the slot once the underlying connection is released.
type permitReleaseStream struct {
	reader  io.Reader
	release func()
}

func (s *permitReleaseStream) Read(p []byte) (int, error) {
	return s.reader.Read(p)
}

func (s *permitReleaseStream) Close() error {
	var err error
	if closer, ok := s.reader.(io.Closer); ok {
		err = closer.Close()
	}
	s.release()
	return err
}

func (g *hostConcurrencyGate) middleware(next client.Endpoint) client.Endpoint {
	return func(ctx context.Context, req *protocol.Request, resp *protocol.Response) error {
		if req == nil || req.URI() == nil {
			return next(ctx, req, resp)
		}
		key := hostKeyFor(req)
		entry := g.acquireEntry(key)

		select {
		case entry.sem <- struct{}{}:
		default:
			if g.waitTimeout <= 0 {
				g.releaseEntry(key, entry)
				return errs.ErrNoFreeConns
			}
			t := acquireWaitTimer(g.waitTimeout)
			select {
			case entry.sem <- struct{}{}:
				releaseWaitTimer(t)
			case <-t.C:
				releaseWaitTimer(t)
				g.releaseEntry(key, entry)
				return errs.ErrNoFreeConns
			case <-ctx.Done():
				releaseWaitTimer(t)
				g.releaseEntry(key, entry)
				return ctx.Err()
			}
		}

		var releaseOnce sync.Once
		releasePermit := func() {
			releaseOnce.Do(func() {
				<-entry.sem
				g.releaseEntry(key, entry)
			})
		}
		handedOff := false
		defer func() {
			if !handedOff {
				releasePermit()
			}
		}()

		err := next(ctx, req, resp)
		if err == nil && resp != nil && resp.IsBodyStream() {
			if bs := resp.BodyStream(); bs != nil && bs != protocol.NoResponseBody {
				wrapped := &permitReleaseStream{
					reader:  bs,
					release: releasePermit,
				}
				resp.SetBodyStreamNoReset(wrapped, resp.Header.ContentLength())
				handedOff = true
			}
		}
		return err
	}
}
