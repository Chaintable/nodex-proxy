package usage

import (
	"context"
	"crypto/tls"
	"path/filepath"
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/aws_msk_iam_v2"
	"github.com/stretchr/testify/require"
)

type fakeMessageWriter struct {
	messages []kafka.Message
	closed   bool
}

func (w *fakeMessageWriter) WriteMessages(_ context.Context, messages ...kafka.Message) error {
	w.messages = append(w.messages, messages...)
	return nil
}

func (w *fakeMessageWriter) Close() error {
	w.closed = true
	return nil
}

func isolateAWSConfigEnv(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
}

func TestKafkaProducerSerializesRecords(t *testing.T) {
	writer := &fakeMessageWriter{}
	producer := &KafkaProducer{writer: writer}
	record := Record{
		ID:           "5f0e8c2a-9b3d-4c71-a6e4-1d2f3a4b5c6d",
		ClientID:     "instance:019f45e26c307c86bd45ab350bb52ca8",
		Service:      ServiceLeafage,
		ResourceType: ResourceTypeRead,
		Usage:        420,
		Timestamp:    1783568373000,
	}

	require.NoError(t, producer.Write(context.Background(), []Record{record}))
	require.Len(t, writer.messages, 1)
	require.Equal(t, record.ClientID, string(writer.messages[0].Key))
	require.JSONEq(t, `{
		"id":"5f0e8c2a-9b3d-4c71-a6e4-1d2f3a4b5c6d",
		"client_id":"instance:019f45e26c307c86bd45ab350bb52ca8",
		"service":"leafage",
		"resource_type":"read",
		"usage":420,
		"timestamp":1783568373000
	}`, string(writer.messages[0].Value))
}

func TestKafkaProducerConfigurationUsesIAMAndTLS(t *testing.T) {
	isolateAWSConfigEnv(t)

	producer, err := NewKafkaProducer(
		context.Background(),
		[]string{" kafka-1:9098 ", "kafka-2:9098"},
		" custom-usage-topic ",
		"ap-northeast-1",
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = producer.Close() })

	writer, ok := producer.writer.(*kafka.Writer)
	require.True(t, ok)
	require.Equal(t, "custom-usage-topic", writer.Topic)
	require.Equal(t, kafka.RequireAll, writer.RequiredAcks)
	require.False(t, writer.Async)
	require.False(t, writer.AllowAutoTopicCreation)
	require.Equal(t, 3, writer.MaxAttempts)
	_, ok = writer.Balancer.(*kafka.Hash)
	require.True(t, ok)

	transport, ok := writer.Transport.(*kafka.Transport)
	require.True(t, ok)
	require.NotNil(t, transport.TLS)
	require.Equal(t, uint16(tls.VersionTLS12), transport.TLS.MinVersion)
	require.Empty(t, transport.TLS.ServerName)
	require.Equal(t, []string{"custom-usage-topic"}, transport.MetadataTopics)
	require.NotNil(t, transport.SASL)
	require.Equal(t, "AWS_MSK_IAM", transport.SASL.Name())

	mechanism, ok := transport.SASL.(*aws_msk_iam_v2.Mechanism)
	require.True(t, ok)
	require.Equal(t, "ap-northeast-1", mechanism.Region)
}

func TestKafkaProducerResolvesRegionFromEnvOrMSKBroker(t *testing.T) {
	t.Run("from AWS_REGION environment variable", func(t *testing.T) {
		isolateAWSConfigEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")

		producer, err := NewKafkaProducer(
			context.Background(),
			[]string{"kafka-internal:9098"},
			"leafage-usage",
			"",
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = producer.Close() })

		mechanism, ok := producer.transport.SASL.(*aws_msk_iam_v2.Mechanism)
		require.True(t, ok)
		require.Equal(t, "us-east-1", mechanism.Region)
	})

	t.Run("inferred from provisioned MSK broker hostname", func(t *testing.T) {
		isolateAWSConfigEnv(t)

		producer, err := NewKafkaProducer(
			context.Background(),
			[]string{
				"b-1.demo.abcdef.c2.kafka.ap-northeast-1.amazonaws.com:9098",
				"b-2.demo.abcdef.c2.kafka.ap-northeast-1.amazonaws.com:9098",
			},
			"leafage-usage",
			"",
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = producer.Close() })

		mechanism, ok := producer.transport.SASL.(*aws_msk_iam_v2.Mechanism)
		require.True(t, ok)
		require.Equal(t, "ap-northeast-1", mechanism.Region)
	})

	t.Run("inferred from serverless and China MSK broker hostnames", func(t *testing.T) {
		require.Equal(t, "us-west-2", inferMSKRegion([]string{"boot-abc.c2.kafka-serverless.us-west-2.amazonaws.com:9098"}))
		require.Equal(t, "cn-north-1", inferMSKRegion([]string{"b-1.demo.abc.c2.kafka.cn-north-1.amazonaws.com.cn:9098"}))
		require.Empty(t, inferMSKRegion([]string{
			"b-1.demo.abc.c2.kafka.ap-northeast-1.amazonaws.com:9098",
			"b-2.demo.abc.c2.kafka.us-east-1.amazonaws.com:9098",
		}))
	})

	t.Run("fails when region cannot be determined", func(t *testing.T) {
		isolateAWSConfigEnv(t)

		_, err := NewKafkaProducer(
			context.Background(),
			[]string{"kafka-internal:9098"},
			"leafage-usage",
			"",
		)
		require.ErrorContains(t, err, "AWS region")
	})
}

func TestNewKafkaProducerRejectsInvalidBrokers(t *testing.T) {
	_, err := NewKafkaProducer(context.Background(), nil, "topic", "ap-northeast-1")
	require.Error(t, err)
	_, err = NewKafkaProducer(context.Background(), []string{" "}, "topic", "ap-northeast-1")
	require.Error(t, err)
	_, err = NewKafkaProducer(context.Background(), []string{"kafka:9098"}, " ", "ap-northeast-1")
	require.Error(t, err)
}
