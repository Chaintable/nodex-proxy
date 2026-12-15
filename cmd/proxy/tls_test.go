package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Chaintable/nodex-proxy/discovery"
	"github.com/Chaintable/nodex-proxy/lb/lbnode"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// writeTestCert writes a self-signed certificate for 127.0.0.1 with the given
// serial to dir/tls.crt and dir/tls.key, and returns it parsed.
func writeTestCert(t *testing.T, dir string, serial int64) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "rpc-proxy.test"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tls.crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tls.key"), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert
}

func TestTLSServerServesRPCRoutesOverHTTPS(t *testing.T) {
	dir := t.TempDir()
	cert := writeTestCert(t, dir, 1)
	certs, err := newCertReloader(t.Context(), filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"), time.Hour)
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := newTLSServer(ln, certs, func(_ context.Context, c *app.RequestContext) {
		c.String(http.StatusOK, "rpc:"+c.Param("chainId"))
	}, testExitWait)
	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run() }()
	t.Cleanup(func() {
		require.NoError(t, srv.Shutdown(context.Background()))
		require.NoError(t, <-runErr)
	})

	roots := x509.NewCertPool()
	roots.AddCert(cert)
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	get := func(url string) (int, string) {
		resp, err := client.Get(url)
		require.NoError(t, err, url)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err, url)
		return resp.StatusCode, string(body)
	}
	base := "https://" + ln.Addr().String()

	require.Eventually(t, func() bool {
		resp, err := client.Get(base + "/status")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 5*time.Second, 20*time.Millisecond)
	code, body := get(base + "/1")
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "rpc:1", body)
	// Management routes stay on the admin listener.
	code, _ = get(base + "/1/getAllNodes")
	require.Equal(t, http.StatusNotFound, code)

	// The listener speaks TLS only.
	_, err = (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Get("http://" + ln.Addr().String() + "/status")
	require.Error(t, err)
}

// A request that arrives over HTTPS is still forwarded to its node over plain
// HTTP, through the same reverse proxy the load balancer uses.
func TestTLSServerForwardsToPlaintextNode(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_, _ = w.Write(append([]byte("node:"), body...))
	}))
	defer upstream.Close()
	host, port, err := net.SplitHostPort(upstream.Listener.Addr().String())
	require.NoError(t, err)
	portNum, err := strconv.Atoi(port)
	require.NoError(t, err)
	node, err := lbnode.New("node", host, portNum, 100, discovery.NodeTypeState)
	require.NoError(t, err)

	dir := t.TempDir()
	cert := writeTestCert(t, dir, 1)
	certs, err := newCertReloader(t.Context(), filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"), time.Hour)
	require.NoError(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := newTLSServer(ln, certs, node.ReverseProxy.ServeHTTP, testExitWait)
	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run() }()
	t.Cleanup(func() {
		require.NoError(t, srv.Shutdown(context.Background()))
		require.NoError(t, <-runErr)
	})

	roots := x509.NewCertPool()
	roots.AddCert(cert)
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	var body []byte
	require.Eventually(t, func() bool {
		resp, err := client.Post("https://"+ln.Addr().String()+"/1", "application/json", strings.NewReader("ping"))
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		body, err = io.ReadAll(resp.Body)
		return err == nil && resp.StatusCode == http.StatusOK
	}, 5*time.Second, 20*time.Millisecond)
	require.Equal(t, "node:ping", string(body))
}

func TestCertReloaderServesRenewedCertificate(t *testing.T) {
	dir := t.TempDir()
	writeTestCert(t, dir, 1)
	certs, err := newCertReloader(t.Context(), filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"), 10*time.Millisecond)
	require.NoError(t, err)
	serial := func() int64 {
		pair, err := certs.getCertificate(nil)
		require.NoError(t, err)
		return pair.Leaf.SerialNumber.Int64()
	}
	require.Equal(t, int64(1), serial())

	writeTestCert(t, dir, 2)
	require.Eventually(t, func() bool { return serial() == 2 }, 5*time.Second, 10*time.Millisecond)
}

func TestCertReloaderKeepsPreviousCertificateOnFailure(t *testing.T) {
	dir := t.TempDir()
	writeTestCert(t, dir, 1)
	certFile := filepath.Join(dir, "tls.crt")
	certs, err := newCertReloader(t.Context(), certFile, filepath.Join(dir, "tls.key"), 10*time.Millisecond)
	require.NoError(t, err)

	before := testutil.ToFloat64(certReloadErrors)
	require.NoError(t, os.WriteFile(certFile, []byte("not a certificate"), 0o600))
	require.Eventually(t, func() bool { return testutil.ToFloat64(certReloadErrors) > before }, 5*time.Second, 10*time.Millisecond)
	pair, err := certs.getCertificate(nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), pair.Leaf.SerialNumber.Int64())
}

func TestCertReloaderRequiresLoadableCertificateAtStart(t *testing.T) {
	dir := t.TempDir()
	_, err := newCertReloader(t.Context(), filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"), time.Hour)
	require.ErrorContains(t, err, "tls.cert_file")
}
