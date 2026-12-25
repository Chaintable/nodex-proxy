package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"strings"
	"sync"
	"time"

	"github.com/Chaintable/nodex-proxy/config"
	"github.com/Chaintable/nodex-proxy/discovery/etcd"
	"github.com/Chaintable/nodex-proxy/http_handler"
	"github.com/Chaintable/nodex-proxy/lb"
	"github.com/Chaintable/nodex-proxy/lb/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/Chaintable/nodex-proxy/usage"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/adaptor"
	"github.com/cloudwego/hertz/pkg/route"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

const (
	rpcMaxKeepBodySize         = 64 << 10
	maxUpstreamAttempts        = 3
	shutdownRequestBuffer      = 5 * time.Second
	maxExitWait                = time.Duration(1<<63 - 1)
	metricsMaxRequestsInFlight = 4
)

type rpcRequestHandler interface {
	ServeHTTP(context.Context, *app.RequestContext, string)
}

type usageRecorder interface {
	Record(string, time.Duration)
}

func newRPCRequestHandler(handler rpcRequestHandler, recorder usageRecorder) app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		chainID := c.Param("chainId")
		if recorder == nil {
			handler.ServeHTTP(ctx, c, chainID)
			return
		}

		start := time.Now()
		clientID := c.Request.Header.Get("client-id")
		_, collectUsage := lb.ParseBaseChainID(chainID)
		defer func() {
			if collectUsage {
				recorder.Record(clientID, time.Since(start))
			}
		}()
		handler.ServeHTTP(ctx, c, chainID)
	}
}

func gracefulExitWait(proxyConfig *types.Config) time.Duration {
	if proxyConfig == nil {
		return shutdownRequestBuffer
	}
	maxTimeoutMS := proxyConfig.DefaultRPCTimeout
	for _, timeoutMS := range proxyConfig.RPCMethodTimeoutConfig {
		if timeoutMS > maxTimeoutMS {
			maxTimeoutMS = timeoutMS
		}
	}
	if maxTimeoutMS <= 0 {
		return shutdownRequestBuffer
	}
	maxPerAttemptMS := int64((maxExitWait - shutdownRequestBuffer) / time.Millisecond / maxUpstreamAttempts)
	perAttemptMS := int64(maxTimeoutMS)
	for _, overheadMS := range []int{proxyConfig.ConnDialTimeout, proxyConfig.ConnMaxWaitTimeout} {
		if overheadMS <= 0 {
			continue
		}
		if int64(overheadMS) > maxPerAttemptMS-perAttemptMS {
			return maxExitWait
		}
		perAttemptMS += int64(overheadMS)
	}
	if perAttemptMS > maxPerAttemptMS {
		return maxExitWait
	}
	return time.Duration(maxUpstreamAttempts*perAttemptMS)*time.Millisecond + shutdownRequestBuffer
}

// newMetricsMux serves only /metrics: metric_listen has to stay reachable by
// the Prometheus scraper, so debugging endpoints live on the admin listener.
func newMetricsMux() *http.ServeMux {
	return newMetricsMuxFor(prometheus.DefaultRegisterer, prometheus.DefaultGatherer)
}

func newMetricsMuxFor(reg prometheus.Registerer, gatherer prometheus.Gatherer) *http.ServeMux {
	mux := http.NewServeMux()
	metricsHandler := promhttp.InstrumentMetricHandler(
		reg, promhttp.HandlerFor(
			gatherer,
			promhttp.HandlerOpts{MaxRequestsInFlight: metricsMaxRequestsInFlight},
		),
	)
	mux.Handle("/metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Connection", "close")
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Body != nil && r.Body != http.NoBody {
			w.Header().Set("Connection", "close")
			r.Body = http.NoBody
		}
		metricsHandler.ServeHTTP(w, r)
	}))
	return mux
}

func newMetricsServer() *http.Server {
	return &http.Server{
		Handler:           newMetricsMux(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

// flushWriter flushes after every write. The hertz adaptor otherwise holds the
// whole response until the handler returns, so a trace would pile up in memory
// instead of streaming to the client as it does under net/http.
type flushWriter struct {
	http.ResponseWriter
	flusher http.Flusher
}

func (w flushWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if err == nil {
		w.flusher.Flush()
	}
	return n, err
}

// newPprofHandler serves net/http/pprof from a private mux, so profiles are
// reachable only where it is mounted: the admin listener.
func newPprofHandler() app.HandlerFunc {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return adaptor.HertzHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The adaptor's writer is an http.Flusher. Assert it rather than fall
		// back, so a hertz change fails loudly instead of re-buffering traces.
		mux.ServeHTTP(flushWriter{ResponseWriter: w, flusher: w.(http.Flusher)}, r)
	}))
}

// registerRPCRoutes registers everything the client-facing listener serves:
// the readiness probe and JSON-RPC. Management endpoints are deliberately not
// here; see registerAdminRoutes.
func registerRPCRoutes(r route.IRoutes, rpcHandler app.HandlerFunc) {
	// Readiness: the process is serving once etcd discovery has been
	// initialised, which main does before registering routes. Without this
	// route the probe fell through to the RPC handler, which answers 200 even
	// to an empty request.
	r.GET("/status", func(_ context.Context, c *app.RequestContext) {
		c.SetStatusCode(http.StatusOK)
	})
	r.Any("/:chainId", rpcHandler)
}

// registerAdminRoutes registers the management API and pprof. They have no
// authentication of their own: they are served only on admin_listen, which
// binds loopback by default and is reached with kubectl port-forward.
func registerAdminRoutes(r route.IRoutes, handler *http_handler.Handler) {
	// Weight management
	r.GET("/getChains", handler.GetAllChainsIDs)
	r.POST("/:chainId/setWeight", handler.SetWeight)
	r.GET("/:chainId/getWeight", handler.GetWeight)
	r.DELETE("/:chainId/deleteWeight", handler.DeleteWeight)

	r.GET("/:chainId/getAllNodes", handler.GetAllNodes)
	r.GET("/:chainId/debug_chooseOneNode", handler.ChooseOneNode)
	r.POST("/:chainId/addNode", handler.AddNode)
	r.DELETE("/:chainId/deleteNode/:nodeKey", handler.DeleteNode)
	r.PUT("/:chainId/updateNode/:nodeKey", handler.UpdateNode)
	r.POST("/:chainId/addLocalNode", handler.AddLocalNode)
	r.DELETE("/:chainId/deleteLocalNode/:nodeKey", handler.DeleteLocalNode)

	// Method route management
	r.POST("/:chainId/addMethodRoute", handler.AddMethodRoute)
	r.POST("/:chainId/removeMethodRoute", handler.RemoveMethodRoute)
	r.DELETE("/:chainId/deleteMethodRoute/:method", handler.DeleteMethodRoute)
	r.GET("/:chainId/getAllMethodRoutes", handler.GetMethodRoutes)
	r.GET("/:chainId/getMethodRoute/:method", handler.GetMethodRoute)

	// Writer management
	r.GET("/:chainId/writers", handler.GetWriters)
	r.POST("/:chainId/writers/switchLeader", handler.SwitchLeader)
	r.GET("/:chainId/writers/leader", handler.GetLeaderStatus)

	// Local mirror management (memory only)
	r.POST("/:chainId/addLocalMirror", handler.AddLocalMirror)
	r.DELETE("/:chainId/deleteLocalMirror", handler.DeleteLocalMirror)
	r.DELETE("/:chainId/deleteAllLocalMirrors", handler.DeleteAllLocalMirrors)

	// Persistent mirror management (etcd)
	r.POST("/:chainId/addMirror", handler.AddMirror)
	r.DELETE("/:chainId/deleteMirror", handler.DeleteMirror)
	r.DELETE("/:chainId/deleteAllMirrors", handler.DeleteAllMirrors)

	// Mirror queries (memory)
	r.GET("/:chainId/getMirrors", handler.GetMirrors)
	r.GET("/getAllMirrors", handler.GetAllMirrors)

	r.Any("/debug/pprof/*path", newPprofHandler())
}

func newRPCServer(hostPort string, exitWait time.Duration) *server.Hertz {
	return server.Default(
		server.WithMaxKeepBodySize(rpcMaxKeepBodySize),
		server.WithHostPorts(hostPort),
		server.WithExitWaitTime(exitWait),
	)
}

// newAdminServer serves the admin routes on ln. main binds ln itself so that
// an unusable admin_listen fails startup rather than a background goroutine.
// Client disconnects cancel the request context, so an abandoned CPU profile
// or trace stops instead of running out its duration and blocking the next.
// exitWait is the drain budget for in-flight requests such as etcd writes.
// Keep-alive is off: an idle kept-alive connection counts as active to netpoll
// and would hold the drain for all of exitWait, and admin traffic is too light
// to need connection reuse.
func newAdminServer(ln net.Listener, handler *http_handler.Handler, exitWait time.Duration) *server.Hertz {
	h := server.Default(
		server.WithListener(ln),
		server.WithSenseClientDisconnection(true),
		server.WithExitWaitTime(exitWait),
		server.WithKeepAlive(false),
	)
	registerAdminRoutes(h, handler)
	return h
}

// drainAlongside starts other's graceful shutdown as soon as rpc begins its
// own, so other's drain overlaps RPC draining instead of adding to it. The
// returned wait blocks until that drain is done, starting it first if rpc
// never ran its shutdown hooks (it exited on an error instead of a signal).
// main uses it for the admin server and the HTTPS server.
//
// Like Spin for the RPC server, hertz ignores a Shutdown that lands before the
// server has finished starting. main exits shortly after wait returns, so a
// server that starts that late does not outlive the process.
func drainAlongside(rpc, other *server.Hertz) (wait func()) {
	var once sync.Once
	done := make(chan struct{})
	start := func() {
		once.Do(func() {
			go func() {
				defer close(done)
				if err := other.Shutdown(context.Background()); err != nil {
					log.Warn("server shutdown", log.Any("addr", other.GetOptions().Addr), log.Any("error", err.Error()))
				}
			}()
		})
	}
	rpc.OnShutdown = append(rpc.OnShutdown, func(context.Context) { start() })
	return func() {
		start()
		<-done
	}
}

// listensOnLoopbackOnly judges the address ln actually bound, so a host name
// that resolves elsewhere or an unspecified address (0.0.0.0, ::) counts as
// reachable from the network.
func listensOnLoopbackOnly(ln net.Listener) bool {
	addr, ok := ln.Addr().(*net.TCPAddr)
	return ok && addr.IP.IsLoopback()
}

func parseCmdlineAndLoadConfig() config.Config {
	cmdlineConfig := config.Config{}

	flag.StringVar(&cmdlineConfig.Listen, "listen", "", "listen")

	configFilePath := flag.String("config", "", "config file")

	flag.Parse()

	// load file config
	fileConfig := config.LoadConfig(*configFilePath)

	// override file config with cmdline config
	if cmdlineConfig.Listen != "" {
		fileConfig.Listen = cmdlineConfig.Listen
	}

	return fileConfig
}

func main() {
	cmdlineAndLoadConfig := parseCmdlineAndLoadConfig()
	log.InitLogger(cmdlineAndLoadConfig.LogLevel)

	// GOMAXPROCS follows the container CPU limit natively since Go 1.25.

	log.Info("cmdlineAndLoadConfig: %", zap.Any("cmdlineAndLoadConfig", cmdlineAndLoadConfig))

	if err := cmdlineAndLoadConfig.ValidateAdminListen(); err != nil {
		log.Fatal("invalid admin_listen", err)
	}
	adminListener, err := net.Listen("tcp", cmdlineAndLoadConfig.AdminListen)
	if err != nil {
		log.Fatal("admin listen failed", err)
	}
	if !listensOnLoopbackOnly(adminListener) {
		log.Warn("admin listener is not loopback-only: the unauthenticated management API and pprof are reachable from the network",
			log.Any("admin_listen", cmdlineAndLoadConfig.AdminListen),
			log.Any("bound", adminListener.Addr().String()))
	}

	var usageCollector *usage.Collector
	if cmdlineAndLoadConfig.Usage.Enabled() {
		if err := cmdlineAndLoadConfig.Usage.Validate(); err != nil {
			log.Fatal("invalid usage configuration", err)
		}
		usageTopic := strings.TrimSpace(cmdlineAndLoadConfig.Usage.KafkaTopic)
		usageInitCtx, usageInitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		usageProducer, err := usage.NewKafkaProducer(
			usageInitCtx,
			cmdlineAndLoadConfig.Usage.KafkaBrokers,
			usageTopic,
			cmdlineAndLoadConfig.Usage.AWSRegion,
		)
		usageInitCancel()
		if err != nil {
			log.Fatal("failed to initialize usage Kafka producer", err)
		}
		usageCollector = usage.NewCollector(usageProducer, cmdlineAndLoadConfig.Usage.ReportInterval)
		log.Info("usage collection enabled",
			log.Any("topic", usageTopic),
			log.Any("report_interval", cmdlineAndLoadConfig.Usage.ReportInterval))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nodeRefresher, err := etcd.New(ctx, cmdlineAndLoadConfig.EtcdEndpoints, cmdlineAndLoadConfig.ProxyConfig.EtcdPrefix)
	if err != nil {
		log.Fatal("New refresher failed: %v\n", err)
	}
	defer nodeRefresher.Close()
	nodeChannel, heightChan, gatewayChannel, mirrorChannel, versionChannel, err := nodeRefresher.Init(ctx)
	if err != nil {
		log.Fatal("Init node refresher failed: %v\n", err)
	}

	heightMap := jsonrpc.NewHeightMap()
	mirrorLimiter := jsonrpc.NewMirrorLimiter()
	loadBalancer := lb.NewLoadBalancer(
		ctx,
		*cmdlineAndLoadConfig.ProxyConfig,
		heightMap, mirrorLimiter, nodeChannel, heightChan, gatewayChannel, mirrorChannel, versionChannel)
	go loadBalancer.BackgroundRefreshNode()

	go func() {
		mServer := newMetricsServer()
		// 启动服务器
		listener, err := net.Listen("tcp", fmt.Sprintf(":%s", cmdlineAndLoadConfig.MetricListen))
		if err != nil {
			log.Fatal("listen failed: %v\n", err)
		}
		err = mServer.Serve(listener)
		if err != nil {
			return
		}
	}()

	handler := http_handler.NewHandler(loadBalancer.NodeSelector, loadBalancer.GatewayStrategy, nodeRefresher.Client(), cmdlineAndLoadConfig.ProxyConfig.EtcdPrefix, nodeChannel, loadBalancer)
	// The RPC and admin listeners drain concurrently with the same budget, so
	// admin requests keep the drain time they had on the shared listener.
	exitWait := gracefulExitWait(cmdlineAndLoadConfig.ProxyConfig)
	adminServer := newAdminServer(adminListener, handler, exitWait)
	go func() {
		if err := adminServer.Run(); err != nil {
			log.Error("admin server stopped", err)
		}
	}()
	log.Info("admin API listening", log.Any("addr", adminListener.Addr().String()))

	h := newRPCServer(fmt.Sprintf("0.0.0.0:%s", cmdlineAndLoadConfig.Listen), exitWait)

	var recorder usageRecorder
	if usageCollector != nil {
		recorder = usageCollector
	}
	rpcHandler := newRPCRequestHandler(loadBalancer, recorder)
	registerRPCRoutes(h, rpcHandler)
	waitAdminDrained := drainAlongside(h, adminServer)

	waitTLSDrained := func() {}
	if tlsConfig := cmdlineAndLoadConfig.TLS; tlsConfig.Enabled() {
		certs, err := newCertReloader(ctx, tlsConfig.CertFile, tlsConfig.KeyFile, certReloadInterval)
		if err != nil {
			log.Fatal("load tls certificate failed", err)
		}
		tlsListener, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%s", tlsConfig.Listen))
		if err != nil {
			log.Fatal("tls listen failed", err)
		}
		tlsServer := newTLSServer(tlsListener, certs, rpcHandler, exitWait)
		go func() {
			// Unlike the admin server, this one carries client traffic: a
			// process that lost it must not keep looking healthy.
			if err := tlsServer.Run(); err != nil {
				log.Fatal("HTTPS server stopped", err)
			}
		}()
		log.Info("HTTPS listening", log.Any("addr", tlsListener.Addr().String()))
		waitTLSDrained = drainAlongside(h, tlsServer)
	}

	h.Spin()
	// HTTPS requests record usage too, so they finish before the collector closes.
	waitTLSDrained()

	if usageCollector != nil {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := usageCollector.Close(shutdownCtx); err != nil {
			log.Error("failed to flush usage records during shutdown", err)
		}
		shutdownCancel()
	}

	waitAdminDrained()
}
