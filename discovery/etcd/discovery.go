package etcd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	json "github.com/bytedance/sonic"

	"github.com/Chaintable/nodex-proxy/discovery"
	"github.com/Chaintable/nodex-proxy/lib/log"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type Discover struct {
	etcdClient *clientv3.Client

	// kv and watcher default to etcdClient; they are interfaces so tests can
	// inject fakes for the watch/resync logic.
	kv      clientv3.KV
	watcher clientv3.Watcher

	quit chan struct{}

	nodeChannel    chan *discovery.TargetNode
	heightChan     chan *discovery.ChainHeight
	gatewayChannel chan *discovery.Gateway
	mirrorChannel  chan *discovery.MirrorTarget
	versionChannel chan *discovery.ChainVersion
	keyPrefix      string
	// watchRevision is the revision of the last snapshot or processed watch
	// response; watches resume from watchRevision+1 so no event is skipped
	// or delivered twice.
	watchRevision int64
	// knownKeys maps every delivered key to its last seen value. It lets a
	// resync after compaction synthesize DELETE events for keys that
	// disappeared while the watch was broken, and serves as a PrevKV
	// fallback. Only the Init goroutine and the watch goroutine touch it,
	// strictly one after the other, so no lock is needed.
	knownKeys map[string][]byte
}

const (
	EVENT_PUT = 0 + iota
	EVENT_DELETE
)

var (
	lastBlockPattern   = regexp.MustCompile(`^(?P<chain>.*?)/lastBlockNumber$`)
	nodesPattern       = regexp.MustCompile(`^(?P<chain>.*?)/nodes/(?P<node>.*?)$`)
	nativeNodesPattern = regexp.MustCompile(`^(?P<chain>.*?)/nativeNodes/(?P<node>.*?)$`)
	gateWayPattern     = regexp.MustCompile(`^(?P<chain>.*?)/gateway$`)
	mirrorPattern      = regexp.MustCompile(`^(?P<chain>.*?)/mirror/(?P<addr>.*?)$`)
	versionPattern     = regexp.MustCompile(`^(?P<chain>.*?)/version$`)
)

func New(ctx context.Context, etcdEndpoints []string, keyPrefix string) (*Discover, error) {
	log.Info("Init Discover etcd endpoints", log.Any("endpoints", etcdEndpoints))
	etcdCli, err := NewEtcdClient(ctx, etcdEndpoints)
	if err != nil {
		log.Fatal("connecting etcd failed", err)
	}
	refresher := &Discover{
		etcdClient: etcdCli,
		kv:         etcdCli,
		watcher:    etcdCli,
		quit:       make(chan struct{}),
		keyPrefix:  keyPrefix,
		knownKeys:  make(map[string][]byte),
	}

	return refresher, err
}

func NewEtcdClient(ctx context.Context, etcdEndpoints []string) (*clientv3.Client, error) {
	etcdCli, err := clientv3.New(clientv3.Config{
		Endpoints:   etcdEndpoints,
		DialTimeout: 5 * time.Second,
	})
	return etcdCli, err
}

// Client returns the etcd client, for callers that write the keys this
// Discover watches.
func (r *Discover) Client() *clientv3.Client {
	return r.etcdClient
}

func (r *Discover) Close() error {
	close(r.quit)
	return r.etcdClient.Close()
}

func (r *Discover) Init(ctx context.Context) (chan *discovery.TargetNode, <-chan *discovery.ChainHeight, <-chan *discovery.Gateway, <-chan *discovery.MirrorTarget, <-chan *discovery.ChainVersion, error) {
	// Initial request to get the current value of the key

	resp, err := r.kv.Get(ctx, r.keyPrefix, clientv3.WithPrefix())
	log.Info("get key resp", log.Any("resp", resp), log.Any("key", r.keyPrefix))
	if err != nil {
		log.Error("failed to get initial value", err)
		return nil, nil, nil, nil, nil, err
	}
	// Size each channel to hold at least the full initial snapshot: Init
	// populates the channels synchronously before returning them to callers
	// that start their consumer goroutines afterwards, so a fixed 1000-slot
	// buffer deadlocked once any category exceeded 1000 keys.
	chanCap := max(1000, len(resp.Kvs))
	nodeChannel := make(chan *discovery.TargetNode, chanCap)
	heightChannel := make(chan *discovery.ChainHeight, chanCap)
	gatewayChannel := make(chan *discovery.Gateway, chanCap)
	mirrorChannel := make(chan *discovery.MirrorTarget, chanCap)
	versionChannel := make(chan *discovery.ChainVersion, chanCap)
	r.nodeChannel = nodeChannel
	r.heightChan = heightChannel
	r.gatewayChannel = gatewayChannel
	r.mirrorChannel = mirrorChannel
	r.versionChannel = versionChannel

	for _, kv := range resp.Kvs {
		if err := r.dispatchPut(ctx, string(kv.Key), kv.Value); err != nil {
			return nil, nil, nil, nil, nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, nil, nil, err
	}
	select {
	case <-r.quit:
		return nil, nil, nil, nil, nil, errDiscoverClosed
	default:
	}
	r.watchRevision = resp.Header.Revision
	go r.watchConfig(ctx)

	return nodeChannel, heightChannel, gatewayChannel, mirrorChannel, versionChannel, nil
}

func (r *Discover) watchConfig(ctx context.Context) {
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	for {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		select {
		case <-r.quit:
			return
		default:
		}

		// Resume from the revision right after the last one we processed so
		// etcd replays everything missed during a disconnect; skipping ahead
		// to the latest revision would silently drop PUT/DELETE events.
		watchChan := r.watcher.Watch(ctx, r.keyPrefix, clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithRev(r.watchRevision+1))
		err := r.processWatchEvents(ctx, watchChan)
		if err == nil {
			return // quit 信号触发时退出
		}
		if ctx != nil && ctx.Err() != nil {
			return
		}
		log.Error("watch channel error, will retry", err)

		timer := time.NewTimer(time.Second)
		select {
		case <-r.quit:
			timer.Stop()
			return
		case <-ctxDone:
			timer.Stop()
			return
		case <-timer.C: // 重连前等待1秒
		}

		if errors.Is(err, errWatchCompacted) {
			// The revision we need was compacted away and can no longer be
			// replayed; reconcile against a fresh snapshot instead.
			if err := r.resync(ctx); err != nil {
				if (ctx != nil && ctx.Err() != nil) || errors.Is(err, errDiscoverClosed) {
					return
				}
				log.Error("failed to resync after compaction, will retry", err)
			}
		}
	}
}

// errWatchCompacted marks a watch failure whose missed events cannot be
// replayed, requiring a full snapshot resync.
var (
	errWatchCompacted = errors.New("watch revision compacted")
	errDiscoverClosed = errors.New("discover closed")
)

// resync reconciles local state with a fresh snapshot: it synthesizes
// DELETE events for known keys that disappeared while the watch was broken
// and re-dispatches keys whose value changed. Unchanged keys are skipped so
// a resync does not flood consumers (every replayed node PUT would trigger
// a fresh health check).
func (r *Discover) resync(ctx context.Context) error {
	resp, err := r.kv.Get(ctx, r.keyPrefix, clientv3.WithPrefix())
	if err != nil {
		return err
	}

	liveKeys := make(map[string]struct{}, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		liveKeys[string(kv.Key)] = struct{}{}
	}
	for key, lastValue := range r.knownKeys {
		if _, ok := liveKeys[key]; !ok {
			log.Info("synthesizing delete for key removed while watch was broken", log.Any("key", key))
			if err := r.dispatchDelete(ctx, key, lastValue); err != nil {
				return err
			}
		}
	}
	for _, kv := range resp.Kvs {
		key := string(kv.Key)
		if lastValue, ok := r.knownKeys[key]; ok && bytes.Equal(lastValue, kv.Value) {
			continue
		}
		if err := r.dispatchPut(ctx, key, kv.Value); err != nil {
			return err
		}
	}

	r.watchRevision = resp.Header.Revision
	return nil
}

func (r *Discover) processWatchEvents(ctx context.Context, watchChan clientv3.WatchChan) error {
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	for {
		select {
		case <-r.quit:
			return nil
		case <-ctxDone:
			return ctx.Err()
		case watchResp, ok := <-watchChan:
			if !ok {
				return fmt.Errorf("watch channel closed")
			}
			if watchResp.CompactRevision != 0 {
				return fmt.Errorf("watch revision compacted at %d: %w", watchResp.CompactRevision, errWatchCompacted)
			}
			if err := watchResp.Err(); err != nil {
				if errors.Is(err, rpctypes.ErrCompacted) {
					return fmt.Errorf("watch response error: %v: %w", err, errWatchCompacted)
				}
				return fmt.Errorf("watch response error: %w", err)
			}
			if watchResp.Canceled {
				return fmt.Errorf("watch canceled")
			}
			for _, event := range watchResp.Events {
				var dispatchErr error
				if event.Type == clientv3.EventTypePut {
					dispatchErr = r.dispatchPut(ctx, string(event.Kv.Key), event.Kv.Value)
				} else {
					var prevValue []byte
					if event.PrevKv != nil {
						prevValue = event.PrevKv.Value
					}
					dispatchErr = r.dispatchDelete(ctx, string(event.Kv.Key), prevValue)
				}
				if dispatchErr != nil {
					if errors.Is(dispatchErr, errDiscoverClosed) {
						return nil
					}
					return dispatchErr
				}
			}
			r.watchRevision = watchResp.Header.Revision
		}
	}
}

type keyKind int

const (
	keyUnknown keyKind = iota
	keyNode
	keyNativeNode
	keyHeight
	keyGateway
	keyMirror
	keyVersion
)

// parseKey classifies an etcd key and returns its chain ID and, for node and
// mirror keys, the node key or mirror address key.
func parseKey(key string) (kind keyKind, chainId, sub string) {
	for _, p := range []struct {
		kind    keyKind
		pattern *regexp.Regexp
		sub     string
	}{
		{keyNode, nodesPattern, "node"},
		{keyNativeNode, nativeNodesPattern, "node"},
		{keyHeight, lastBlockPattern, ""},
		{keyGateway, gateWayPattern, ""},
		{keyMirror, mirrorPattern, "addr"},
		{keyVersion, versionPattern, ""},
	} {
		match := p.pattern.FindStringSubmatch(key)
		if match == nil {
			continue
		}
		chainId = normalizeMultiVersionChainID(match[p.pattern.SubexpIndex("chain")])
		if p.sub != "" {
			sub = match[p.pattern.SubexpIndex(p.sub)]
		}
		return p.kind, chainId, sub
	}
	return keyUnknown, "", ""
}

func sendDiscoveryEvent[T any](ctx context.Context, quit <-chan struct{}, ch chan<- T, v T) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	select {
	case <-quit:
		return errDiscoverClosed
	default:
	}

	if ctx == nil {
		select {
		case ch <- v:
			return nil
		case <-quit:
			return errDiscoverClosed
		}
	}
	select {
	case ch <- v:
		return nil
	case <-quit:
		return errDiscoverClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// dispatchPut parses a PUT for key and forwards it to the matching channel,
// recording the key/value in knownKeys for resync and PrevKV fallback. Only
// the Init goroutine and the watch goroutine may call it.
func (r *Discover) dispatchPut(ctx context.Context, key string, value []byte) error {
	kind, chainId, sub := parseKey(key)
	switch kind {
	case keyNode, keyNativeNode:
		var node discovery.TargetNode
		if err := json.Unmarshal(value, &node); err != nil {
			log.Error("failed to unmarshal value for key", err, log.Any("key", key), log.Any("chain_id", chainId))
			return nil
		}
		node.NodeKey = sub
		node.ChangeType = EVENT_PUT
		node.ChainId = chainId
		if kind == keyNativeNode {
			node.Source = "native"
		}
		if err := sendDiscoveryEvent(ctx, r.quit, r.nodeChannel, &node); err != nil {
			return err
		}
		r.knownKeys[key] = value
	case keyHeight:
		var height discovery.ChainHeight
		if err := json.Unmarshal(value, &height); err != nil {
			log.Error("failed to unmarshal value for key", err, log.Any("key", key), log.Any("chain_id", chainId))
			return nil
		}
		height.ChainId = chainId
		// heights have no DELETE semantics, so they are not tracked in knownKeys
		return sendDiscoveryEvent(ctx, r.quit, r.heightChan, &height)
	case keyGateway:
		var gateway discovery.Gateway
		if err := json.Unmarshal(value, &gateway); err != nil {
			log.Error("failed to unmarshal value for key", err, log.Any("key", key), log.Any("chain_id", chainId))
			return nil
		}
		gateway.ChainId = chainId
		gateway.ChangeType = EVENT_PUT
		if err := sendDiscoveryEvent(ctx, r.quit, r.gatewayChannel, &gateway); err != nil {
			return err
		}
		r.knownKeys[key] = value
	case keyMirror:
		var mirror discovery.MirrorTarget
		if err := json.Unmarshal(value, &mirror); err != nil {
			log.Error("failed to unmarshal mirror target", err, log.Any("key", key), log.Any("chain_id", chainId))
			return nil
		}
		mirror.ChainId = chainId
		mirror.AddrKey = sub
		if err := sendDiscoveryEvent(ctx, r.quit, r.mirrorChannel, &mirror); err != nil {
			return err
		}
		r.knownKeys[key] = value
	case keyVersion:
		if err := sendDiscoveryEvent(ctx, r.quit, r.versionChannel, &discovery.ChainVersion{
			ChainId:    chainId,
			Version:    parseVersionValue(value),
			ChangeType: EVENT_PUT,
		}); err != nil {
			return err
		}
		r.knownKeys[key] = value
	}
	return nil
}

// dispatchDelete parses a DELETE for key and forwards it to the matching
// channel. prevValue may be nil (etcd omits PrevKV in some cases); the last
// value recorded in knownKeys is used as a fallback so consumers still get
// node type/source details. Only the watch goroutine may call it.
func (r *Discover) dispatchDelete(ctx context.Context, key string, prevValue []byte) error {
	if prevValue == nil {
		prevValue = r.knownKeys[key]
	}

	kind, chainId, sub := parseKey(key)
	switch kind {
	case keyNode, keyNativeNode:
		var node discovery.TargetNode
		if prevValue != nil {
			if err := json.Unmarshal(prevValue, &node); err != nil {
				log.Error("failed to unmarshal value for key", err, log.Any("key", key), log.Any("chain_id", chainId))
			}
		}
		node.NodeKey = sub
		node.ChangeType = EVENT_DELETE
		node.ChainId = chainId
		if kind == keyNativeNode {
			node.Source = "native"
		}
		log.Info("node delete event detected", log.Any("key", key), log.Any("chain_id", chainId), log.Any("node_key", sub))
		if err := sendDiscoveryEvent(ctx, r.quit, r.nodeChannel, &node); err != nil {
			return err
		}
	case keyGateway:
		// Deleting a gateway only needs the chain; the old value is irrelevant.
		if err := sendDiscoveryEvent(ctx, r.quit, r.gatewayChannel, &discovery.Gateway{ChainId: chainId, ChangeType: EVENT_DELETE}); err != nil {
			return err
		}
	case keyMirror:
		var mirror discovery.MirrorTarget
		if prevValue != nil {
			if err := json.Unmarshal(prevValue, &mirror); err != nil {
				log.Error("failed to unmarshal mirror target", err, log.Any("key", key), log.Any("chain_id", chainId))
			}
		}
		mirror.ChainId = chainId
		mirror.AddrKey = sub
		mirror.Deleted = true
		if err := sendDiscoveryEvent(ctx, r.quit, r.mirrorChannel, &mirror); err != nil {
			return err
		}
	case keyVersion:
		if err := sendDiscoveryEvent(ctx, r.quit, r.versionChannel, &discovery.ChainVersion{
			ChainId:    chainId,
			Version:    parseVersionValue(prevValue),
			ChangeType: EVENT_DELETE,
		}); err != nil {
			return err
		}
	}
	delete(r.knownKeys, key)
	return nil
}

func normalizeMultiVersionChainID(raw string) string {
	raw = strings.Trim(raw, "/")
	if raw == "" {
		return raw
	}
	return strings.ReplaceAll(raw, "/", "-")
}

func parseVersionValue(value []byte) string {
	if len(value) == 0 {
		return ""
	}
	trimmed := strings.TrimSpace(string(value))
	if trimmed == "" {
		return ""
	}
	var obj struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(value, &obj); err == nil {
		if strings.TrimSpace(obj.Version) != "" {
			return strings.TrimSpace(obj.Version)
		}
	}
	var plain string
	if err := json.Unmarshal(value, &plain); err == nil {
		if strings.TrimSpace(plain) != "" {
			return strings.TrimSpace(plain)
		}
	}
	return strings.Trim(trimmed, "\"")
}
