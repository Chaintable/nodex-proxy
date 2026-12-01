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
	LogLevel      string        `yaml:"log_level"` // debug, info, warn, error
}

// UsageConfig controls the optional process-wide usage collector. Usage
// collection is disabled when KafkaBrokers is empty.
type UsageConfig struct {
	KafkaBrokers   []string      `yaml:"kafka_brokers"`
	KafkaTopic     string        `yaml:"kafka_topic"`
	ReportInterval time.Duration `yaml:"report_interval"`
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

// AdminListenLoopback validates AdminListen and reports whether it binds
// loopback only. An empty host (":8665") or 0.0.0.0 binds every interface.
func (c Config) AdminListenLoopback() (bool, error) {
	host, port, err := net.SplitHostPort(c.AdminListen)
	if err != nil {
		return false, fmt.Errorf("admin_listen %q must be host:port, e.g. 127.0.0.1:8665: %w", c.AdminListen, err)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return false, fmt.Errorf("admin_listen %q: port must be a number in 1-65535", c.AdminListen)
	}
	if host == "localhost" {
		return true, nil
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback(), nil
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
