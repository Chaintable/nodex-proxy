package config

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestExampleConfigLoads(t *testing.T) {
	cfg := LoadConfig("config.example.yaml")
	if cfg.ProxyConfig == nil {
		t.Fatal("expected proxy_config to be set")
	}
	if cfg.Listen == "" {
		t.Fatal("expected listen to be set")
	}
	if cfg.MetricListen == "" {
		t.Fatal("expected metric_listen to be set")
	}
	if len(cfg.EtcdEndpoints) == 0 {
		t.Fatal("expected etcd_endpoints to be set")
	}
	require.Equal(t, "leafage-usage", cfg.Usage.KafkaTopic)
	require.Equal(t, 5*time.Second, cfg.Usage.ReportInterval)
	require.Equal(t, "127.0.0.1:8665", cfg.AdminListen)
}

func TestAdminListenDefaultsToLoopback(t *testing.T) {
	// Configs written before admin_listen existed must not expose the
	// management API: the default binds loopback.
	cfg := defaultConfig
	require.NoError(t, yaml.Unmarshal([]byte("listen: \"8080\"\n"), &cfg))
	require.Equal(t, "127.0.0.1:8665", cfg.AdminListen)
	require.NoError(t, cfg.ValidateAdminListen())
}

func TestValidateAdminListen(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:8665", "localhost:8665", "[::1]:8665", "0.0.0.0:8665", ":8665"} {
		require.NoError(t, Config{AdminListen: addr}.ValidateAdminListen(), addr)
	}
	// A bare port, an empty or zero port (random), or a service name are
	// rejected rather than silently binding something unexpected.
	for _, addr := range []string{"8665", "127.0.0.1:", "127.0.0.1:0", "127.0.0.1:http", "127.0.0.1:70000", ""} {
		require.Error(t, Config{AdminListen: addr}.ValidateAdminListen(), addr)
	}

	// A deployment already serving on 8665 gets a clear error instead of the
	// RPC or metrics listener failing with "address already in use".
	cfg := defaultConfig
	cfg.Listen = "8665"
	require.ErrorContains(t, cfg.ValidateAdminListen(), "listen")
	cfg = defaultConfig
	cfg.MetricListen = "8665"
	require.ErrorContains(t, cfg.ValidateAdminListen(), "metric_listen")
	cfg.AdminListen = "127.0.0.1:9665"
	require.NoError(t, cfg.ValidateAdminListen())
}

func TestValidateAdminListenResolvesServiceNames(t *testing.T) {
	port, err := net.LookupPort("tcp", "http")
	if err != nil {
		t.Skip("no services database:", err)
	}
	cfg := defaultConfig
	cfg.MetricListen = "http"
	cfg.AdminListen = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	require.ErrorContains(t, cfg.ValidateAdminListen(), "metric_listen")
}

func TestUsageConfigDefaultsAndOverrides(t *testing.T) {
	cfg := defaultConfig
	require.NoError(t, yaml.Unmarshal([]byte(`
usage:
  kafka_brokers:
    - kafka-1:9092
    - kafka-2:9092
`), &cfg))
	require.Equal(t, []string{"kafka-1:9092", "kafka-2:9092"}, cfg.Usage.KafkaBrokers)
	require.Equal(t, "leafage-usage", cfg.Usage.KafkaTopic)
	require.Equal(t, 5*time.Second, cfg.Usage.ReportInterval)

	cfg = defaultConfig
	require.NoError(t, yaml.Unmarshal([]byte(`
usage:
  kafka_brokers:
    - kafka-1:9092
  kafka_topic: custom-usage
  report_interval: 12s
`), &cfg))
	require.Equal(t, "custom-usage", cfg.Usage.KafkaTopic)
	require.Equal(t, 12*time.Second, cfg.Usage.ReportInterval)
	require.True(t, cfg.Usage.Enabled())
	require.NoError(t, cfg.Usage.Validate())
}

func TestUsageConfigValidation(t *testing.T) {
	require.NoError(t, (UsageConfig{}).Validate(), "disabled usage needs no Kafka settings")
	require.Error(t, (UsageConfig{
		KafkaBrokers:   []string{"kafka:9092"},
		ReportInterval: time.Second,
	}).Validate())
	require.Error(t, (UsageConfig{
		KafkaBrokers: []string{"kafka:9092"},
		KafkaTopic:   "topic",
	}).Validate())
}
