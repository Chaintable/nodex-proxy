package config

import (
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
	loopback, err := cfg.AdminListenLoopback()
	require.NoError(t, err)
	require.True(t, loopback)
}

func TestAdminListenLoopback(t *testing.T) {
	tests := []struct {
		addr     string
		loopback bool
		wantErr  bool
	}{
		{addr: "127.0.0.1:8665", loopback: true},
		{addr: "localhost:8665", loopback: true},
		{addr: "[::1]:8665", loopback: true},
		{addr: "0.0.0.0:8665"},
		{addr: ":8665"},
		{addr: "10.0.0.5:8665"},
		{addr: "8665", wantErr: true},
		{addr: "127.0.0.1:", wantErr: true},
		{addr: "127.0.0.1:0", wantErr: true},
		{addr: "127.0.0.1:http", wantErr: true},
		{addr: "", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.addr, func(t *testing.T) {
			loopback, err := Config{AdminListen: tt.addr}.AdminListenLoopback()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.loopback, loopback)
		})
	}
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
