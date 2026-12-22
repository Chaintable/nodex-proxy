package config

import (
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Chaintable/nodex-proxy/types"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Listen       string `yaml:"listen"`
	MetricListen string `yaml:"metric_listen"`
	// AdminListen is the host:port of the management API and pprof. They have
	// no authentication, so it defaults to loopback; operators reach it with
	// kubectl port-forward.
	AdminListen   string        `yaml:"admin_listen"`
	EtcdEndpoints []string      `yaml:"etcd_endpoints"`
	ProxyConfig   *types.Config `yaml:"proxy_config"`
	Usage         UsageConfig   `yaml:"usage"`
	TLS           TLSConfig     `yaml:"tls"`
	LogLevel      string        `yaml:"log_level"` // debug, info, warn, error
}

// UsageConfig controls the optional process-wide usage collector. Usage
// collection is disabled when KafkaBrokers is empty. Connections always use
// AWS MSK IAM authentication over TLS.
type UsageConfig struct {
	KafkaBrokers   []string      `yaml:"kafka_brokers"`
	KafkaTopic     string        `yaml:"kafka_topic"`
	ReportInterval time.Duration `yaml:"report_interval"`
	AWSRegion      string        `yaml:"aws_region"`
}

// TLSConfig controls the optional HTTPS listener, which serves the same
// routes as listen. It is disabled when Listen is empty.
type TLSConfig struct {
	// Listen is a port, like the top-level listen.
	Listen   string `yaml:"listen"`
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
}

func (c TLSConfig) Enabled() bool {
	return c.Listen != ""
}

var defaultConfig = Config{
	Listen:       "8663",
	MetricListen: "8664",
	AdminListen:  "127.0.0.1:8665",
	Usage: UsageConfig{
		KafkaTopic:     "leafage-usage",
		ReportInterval: 5 * time.Second,
	},
}

func (c UsageConfig) Enabled() bool {
	return len(c.KafkaBrokers) > 0
}

func (c UsageConfig) Validate() error {
	if !c.Enabled() {
		return nil
	}
	if strings.TrimSpace(c.KafkaTopic) == "" {
		return fmt.Errorf("usage.kafka_topic cannot be blank")
	}
	if c.ReportInterval <= 0 {
		return fmt.Errorf("usage.report_interval must be positive")
	}
	return nil
}

// ValidateAdminListen checks that AdminListen is host:port with an explicit
// numeric port that listen and metric_listen do not also use; it must run
// after command-line overrides. Whether the listener is loopback-only is
// judged from the address it actually binds, not from the configured name.
func (c Config) ValidateAdminListen() error {
	_, port, err := net.SplitHostPort(c.AdminListen)
	if err != nil {
		return fmt.Errorf("admin_listen %q must be host:port, e.g. 127.0.0.1:8665: %w", c.AdminListen, err)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("admin_listen %q: port must be a number in 1-65535", c.AdminListen)
	}
	others := []struct{ key, port string }{
		{"listen", c.Listen},
		{"metric_listen", c.MetricListen},
	}
	if c.TLS.Enabled() {
		others = append(others, struct{ key, port string }{"tls.listen", c.TLS.Listen})
	}
	for _, other := range others {
		// listen and metric_listen are passed to net.Listen as-is, so they
		// may be service names.
		if m, err := net.LookupPort("tcp", other.port); err == nil && m == n {
			return fmt.Errorf("admin_listen %q uses the same port as %s; set admin_listen to a free port", c.AdminListen, other.key)
		}
	}
	return nil
}

func LoadConfig(configPath string) Config {
	configFile, err := os.Open(configPath)
	if err != nil {
		log.Fatalf("open config file error: %v\n", err)
	}
	defer configFile.Close()

	var config = defaultConfig
	parser := yaml.NewDecoder(configFile)
	err = parser.Decode(&config)
	if err != nil {
		log.Fatalf("parse config file error: %v\n", err)
	}
	types.FillWithDefaultConfig(config.ProxyConfig)
	return config
}
