package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// certReloadInterval is how often the HTTPS listener reads its certificate
// files again. Certificates are renewed well before they expire, so a renewed
// one is served within minutes and without a restart.
const certReloadInterval = 5 * time.Minute

var certReloadErrors = promauto.NewCounter(prometheus.CounterOpts{
	Namespace: "jrpcx",
	Subsystem: "tls",
	Name:      "cert_reload_errors_total",
	Help:      "Reloads of the HTTPS listener's certificate that failed and kept the previous certificate.",
})

// certReloader serves a certificate and key from files and reads them again
// every interval. A pair that fails to load is logged and counted in
// jrpcx_tls_cert_reload_errors_total, and the previous pair stays in use.
type certReloader struct {
	certFile, keyFile string
	pair              atomic.Pointer[tls.Certificate]
}

// newCertReloader loads the pair, which has to succeed, and reloads it every
// interval until ctx ends.
func newCertReloader(ctx context.Context, certFile, keyFile string, interval time.Duration) (*certReloader, error) {
	r := &certReloader{certFile: certFile, keyFile: keyFile}
	if err := r.reload(); err != nil {
		return nil, err
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := r.reload(); err != nil {
					certReloadErrors.Inc()
					log.Error("reload tls certificate; keeping the previous one", err)
				}
			}
		}
	}()
	return r, nil
}

func (r *certReloader) reload() error {
	pair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return fmt.Errorf("load tls.cert_file %q and tls.key_file %q: %w", r.certFile, r.keyFile, err)
	}
	prev := r.pair.Swap(&pair)
	if prev == nil || prev.Leaf.SerialNumber.Cmp(pair.Leaf.SerialNumber) != 0 {
		log.Info("loaded tls certificate",
			log.Any("cert_file", r.certFile),
			log.Any("serial", pair.Leaf.SerialNumber.Text(16)),
			log.Any("not_after", pair.Leaf.NotAfter))
	}
	return nil
}

func (r *certReloader) getCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.pair.Load(), nil
}

// newTLSServer serves the client-facing routes over HTTPS on ln, next to the
// plaintext RPC server. It does not ask clients for a certificate. hertz runs
// a TLS server on the standard library transport, since netpoll has no TLS;
// the plaintext server is a separate engine and stays on netpoll.
func newTLSServer(ln net.Listener, certs *certReloader, rpcHandler app.HandlerFunc, exitWait time.Duration) *server.Hertz {
	h := server.Default(
		server.WithMaxKeepBodySize(rpcMaxKeepBodySize),
		server.WithListener(ln),
		server.WithTLS(&tls.Config{
			MinVersion:     tls.VersionTLS13,
			GetCertificate: certs.getCertificate,
		}),
		server.WithExitWaitTime(exitWait),
	)
	registerRPCRoutes(h, func(ctx context.Context, c *app.RequestContext) {
		// hertz marks a request read from a TLS connection, and its client
		// then dials with TLS whichever host the request is forwarded to. TLS
		// ends at this listener: nodes are reached over plain HTTP.
		c.Request.SetIsTLS(false)
		rpcHandler(ctx, c)
	})
	return h
}
