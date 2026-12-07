package usage

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/aws_msk_iam_v2"
)

const kafkaBatchTimeout = 10 * time.Millisecond

type messageWriter interface {
	WriteMessages(context.Context, ...kafka.Message) error
	Close() error
}

// KafkaProducer serializes usage records and writes them to Kafka over TLS
// using AWS MSK IAM authentication.
type KafkaProducer struct {
	writer    messageWriter
	transport *kafka.Transport
}

// NewKafkaProducer constructs a synchronous, best-effort Kafka producer secured
// with AWS MSK IAM authentication over TLS.
func NewKafkaProducer(ctx context.Context, brokers []string, topic string, awsRegion string) (*KafkaProducer, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(brokers) == 0 {
		return nil, errors.New("usage: at least one Kafka broker is required")
	}
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return nil, errors.New("usage: Kafka topic cannot be blank")
	}

	cleaned := make([]string, 0, len(brokers))
	for _, broker := range brokers {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			return nil, errors.New("usage: Kafka broker cannot be blank")
		}
		cleaned = append(cleaned, broker)
	}

	var loadOpts []func(*awsconfig.LoadOptions) error
	if region := strings.TrimSpace(awsRegion); region != "" {
		loadOpts = append(loadOpts, awsconfig.WithRegion(region))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("usage: load AWS config for Kafka IAM auth: %w", err)
	}
	if strings.TrimSpace(awsCfg.Region) == "" {
		awsCfg.Region = inferMSKRegion(cleaned)
	}
	if strings.TrimSpace(awsCfg.Region) == "" {
		return nil, errors.New("usage: AWS region is required for Kafka IAM auth (set usage.aws_region or AWS_REGION)")
	}

	transport := &kafka.Transport{
		TLS: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
		SASL:           aws_msk_iam_v2.NewMechanism(awsCfg),
		MetadataTopics: []string{topic},
	}

	return &KafkaProducer{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(cleaned...),
			Topic:                  topic,
			Balancer:               &kafka.Hash{},
			MaxAttempts:            3,
			BatchTimeout:           kafkaBatchTimeout,
			WriteTimeout:           flushTimeout,
			RequiredAcks:           kafka.RequireAll,
			Async:                  false,
			AllowAutoTopicCreation: false,
			Transport:              transport,
		},
		transport: transport,
	}, nil
}

func inferMSKRegion(brokers []string) string {
	var inferred string
	for _, broker := range brokers {
		region := extractMSKBrokerRegion(broker)
		if region == "" {
			continue
		}
		if inferred != "" && inferred != region {
			return ""
		}
		inferred = region
	}
	return inferred
}

func extractMSKBrokerRegion(broker string) string {
	host := broker
	if h, _, err := net.SplitHostPort(broker); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	labels := strings.Split(host, ".")
	for i, label := range labels {
		if label != "kafka" && label != "kafka-serverless" {
			continue
		}
		if i+1 >= len(labels) {
			return ""
		}
		region := labels[i+1]
		if region == "" {
			return ""
		}
		suffix := labels[i+2:]
		if (len(suffix) == 2 && suffix[0] == "amazonaws" && suffix[1] == "com") ||
			(len(suffix) == 3 && suffix[0] == "amazonaws" && suffix[1] == "com" && suffix[2] == "cn") {
			return region
		}
	}
	return ""
}

func (p *KafkaProducer) Write(ctx context.Context, records []Record) error {
	if len(records) == 0 {
		return nil
	}

	messages := make([]kafka.Message, 0, len(records))
	for _, record := range records {
		value, err := json.Marshal(record)
		if err != nil {
			return fmt.Errorf("marshal usage record: %w", err)
		}
		messages = append(messages, kafka.Message{
			Key:   []byte(record.ClientID),
			Value: value,
		})
	}
	return p.writer.WriteMessages(ctx, messages...)
}

func (p *KafkaProducer) Close() error {
	err := p.writer.Close()
	if p.transport != nil {
		p.transport.CloseIdleConnections()
	}
	return err
}
