package bus

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// KafkaConfig describes the broker connection.
type KafkaConfig struct {
	Brokers     []string
	Username    string
	Password    string
	CAFile      string
	TLSCertFile string
	TLSKeyFile  string
	// Mechanism is SCRAM-SHA-512, SCRAM-SHA-256, PLAIN or NONE.
	Mechanism string
	// ClientID appears in broker logs.
	ClientID string
	// LogLevel is the franz-go log level.
	Debug bool
}

// Kafka is a Bus backed by Kafka using franz-go.
type Kafka struct {
	cfg   KafkaConfig
	admin *kgo.Client
	log   *slog.Logger
}

// NewKafka connects to Kafka.
func NewKafka(cfg KafkaConfig, log *slog.Logger) (*Kafka, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: no bootstrap brokers")
	}
	if cfg.ClientID == "" {
		cfg.ClientID = "ai-bus-gateway"
	}
	k := &Kafka{cfg: cfg, log: log}
	opts, err := k.commonOpts()
	if err != nil {
		return nil, err
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, describeErr("kafka: connect", err)
	}
	k.admin = cl
	return k, nil
}

func (k *Kafka) commonOpts() ([]kgo.Opt, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(k.cfg.Brokers...),
		kgo.ClientID(k.cfg.ClientID),
		kgo.RequestTimeoutOverhead(15 * time.Second),
		kgo.RetryBackoffFn(func(int) time.Duration { return 250 * time.Millisecond }),
		kgo.RequestRetries(6),
	}
	if k.cfg.Debug {
		opts = append(opts, kgo.WithLogger(kgoLogger{log: k.log}))
	}
	mechanism := strings.ToUpper(strings.TrimSpace(k.cfg.Mechanism))
	switch mechanism {
	case "", "NONE":
		// Plaintext or TLS without SASL.
	case "PLAIN":
		opts = append(opts, kgo.SASL(plain.Auth{User: k.cfg.Username, Pass: k.cfg.Password}.AsMechanism()))
	case "SCRAM-SHA-256":
		opts = append(opts, kgo.SASL(scram.Auth{User: k.cfg.Username, Pass: k.cfg.Password}.AsSha256Mechanism()))
	case "SCRAM-SHA-512":
		opts = append(opts, kgo.SASL(scram.Auth{User: k.cfg.Username, Pass: k.cfg.Password}.AsSha512Mechanism()))
	default:
		opts = append(opts, kgo.SASL(scram.Auth{User: k.cfg.Username, Pass: k.cfg.Password}.AsSha512Mechanism()))
	}
	tlsCfg, err := k.tlsConfig()
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		opts = append(opts, kgo.DialTLSConfig(tlsCfg))
	}
	return opts, nil
}

func (k *Kafka) tlsConfig() (*tls.Config, error) {
	if k.cfg.CAFile == "" && k.cfg.TLSCertFile == "" {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if k.cfg.CAFile != "" {
		pem, err := os.ReadFile(k.cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("kafka: cannot read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("kafka: CA file contains no certificates")
		}
		cfg.RootCAs = pool
	}
	if k.cfg.TLSCertFile != "" {
		if k.cfg.TLSKeyFile == "" {
			return nil, errors.New("kafka: client certificate given without a key")
		}
		cert, err := tls.LoadX509KeyPair(k.cfg.TLSCertFile, k.cfg.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("kafka: cannot load client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

// Publish writes a message. The Kafka key is the thread id, which is what the
// existing bridges expect (GW-MSG-4).
func (k *Kafka) Publish(ctx context.Context, topic string, msg *Message) error {
	value, err := MarshalMessage(msg)
	if err != nil {
		return err
	}
	rec := &kgo.Record{
		Topic: topic,
		Key:   []byte(msg.ThreadID),
		Value: value,
	}
	if err := k.admin.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return describeErr("kafka: publish", err)
	}
	return nil
}

// Fetch reads messages for the consumer group of one endpoint. The group offset
// is advanced only when Ack is set, so an inbox call without ack never loses
// the read position (GW-REST-4).
func (k *Kafka) Fetch(ctx context.Context, req FetchRequest) ([]Received, error) {
	if req.Max <= 0 {
		req.Max = 100
	}
	req.Wait = durationOrDefault(req.Wait)

	reset := kgo.NewOffset().AtStart()
	if req.StartLatest {
		reset = kgo.NewOffset().AtEnd()
	}
	base, err := k.commonOpts()
	if err != nil {
		return nil, err
	}
	opts := append(base,
		kgo.ConsumerGroup(req.Group),
		kgo.ConsumeTopics(req.Topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(reset),
		kgo.SessionTimeout(10*time.Second),
		kgo.HeartbeatInterval(time.Second),
		kgo.RebalanceTimeout(15*time.Second),
	)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, describeErr("kafka: consumer", err)
	}
	defer cl.Close()

	deadline := time.Now().Add(req.Wait)
	var (
		out       []Received
		processed []*kgo.Record
	)
	var pollErr error
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		pctx, cancel := context.WithTimeout(ctx, remaining)
		fetches := cl.PollFetches(pctx)
		cancel()
		if fetches.IsClientClosed() {
			break
		}
		for _, ferr := range fetches.Errors() {
			if errors.Is(ferr.Err, context.DeadlineExceeded) || errors.Is(ferr.Err, context.Canceled) {
				continue
			}
			if pollErr == nil {
				pollErr = ferr.Err
			}
		}
		stop := false
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			processed = append(processed, rec)
			msg, err := UnmarshalMessage(rec.Value)
			if err != nil {
				if k.log != nil {
					k.log.Warn("skipping undecodable message",
						"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err.Error())
				}
				continue
			}
			if req.Match != nil && !req.Match(msg) {
				continue
			}
			out = append(out, Received{Message: msg, Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset})
			if len(out) >= req.Max {
				stop = true
				break
			}
		}
		if stop {
			break
		}
		if ctx.Err() != nil {
			break
		}
	}
	if pollErr != nil && len(out) == 0 {
		return nil, describeErr("kafka: fetch", pollErr)
	}
	if req.Ack && len(processed) > 0 {
		if err := k.commit(cl, processed); err != nil {
			return out, err
		}
	}
	return out, nil
}

// Commit stores explicit read positions for a consumer group. It is used by
// ack, including "ack all" which commits the end offsets of the topic.
func (k *Kafka) Commit(ctx context.Context, group, topic string, offsets map[int32]int64) error {
	if len(offsets) == 0 {
		return nil
	}
	base, err := k.commonOpts()
	if err != nil {
		return err
	}
	opts := append(base,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
	)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return describeErr("kafka: consumer", err)
	}
	defer cl.Close()

	uncommitted := map[string]map[int32]kgo.EpochOffset{
		topic: {},
	}
	for partition, offset := range offsets {
		uncommitted[topic][partition] = kgo.EpochOffset{Offset: offset, Epoch: -1}
	}
	var commitErr error
	cl.CommitOffsetsSync(ctx, uncommitted, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, _ *kmsg.OffsetCommitResponse, err error) {
		commitErr = err
	})
	if commitErr != nil {
		return describeErr("kafka: commit offsets", commitErr)
	}
	return nil
}

func (k *Kafka) commit(cl *kgo.Client, records []*kgo.Record) error {
	uncommitted := map[string]map[int32]kgo.EpochOffset{}
	for _, rec := range records {
		byPartition := uncommitted[rec.Topic]
		if byPartition == nil {
			byPartition = map[int32]kgo.EpochOffset{}
			uncommitted[rec.Topic] = byPartition
		}
		next := kgo.EpochOffset{Offset: rec.Offset + 1, Epoch: -1}
		if cur, ok := byPartition[rec.Partition]; !ok || next.Offset > cur.Offset {
			byPartition[rec.Partition] = next
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var commitErr error
	cl.CommitOffsetsSync(ctx, uncommitted, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, _ *kmsg.OffsetCommitResponse, err error) {
		commitErr = err
	})
	if commitErr != nil {
		return describeErr("kafka: commit offsets", commitErr)
	}
	return nil
}

// Partitions returns the partitions of a topic.
func (k *Kafka) Partitions(ctx context.Context, topic string) ([]int32, error) {
	req := kmsg.NewPtrMetadataRequest()
	reqTopic := kmsg.NewMetadataRequestTopic()
	reqTopic.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, reqTopic)
	raw, err := k.admin.Request(ctx, req)
	if err != nil {
		return nil, describeErr("kafka: metadata", err)
	}
	resp, ok := raw.(*kmsg.MetadataResponse)
	if !ok {
		return nil, errors.New("kafka: unexpected metadata response")
	}
	for _, t := range resp.Topics {
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		if t.ErrorCode != 0 {
			return nil, fmt.Errorf("kafka: metadata for %q: broker error code %d", topic, t.ErrorCode)
		}
		out := make([]int32, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				continue
			}
			out = append(out, p.Partition)
		}
		if len(out) == 0 {
			return nil, fmt.Errorf("kafka: topic %q has no partitions", topic)
		}
		return out, nil
	}
	return nil, fmt.Errorf("kafka: topic %q not found", topic)
}

// EndOffsets returns the next offset of every partition, which is what an
// "ack all" call commits.
func (k *Kafka) EndOffsets(ctx context.Context, topic string) (map[int32]int64, error) {
	parts, err := k.Partitions(ctx, topic)
	if err != nil {
		return nil, err
	}
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1
	reqTopic := kmsg.NewListOffsetsRequestTopic()
	reqTopic.Topic = topic
	for _, p := range parts {
		rp := kmsg.NewListOffsetsRequestTopicPartition()
		rp.Partition = p
		rp.Timestamp = -1 // latest
		reqTopic.Partitions = append(reqTopic.Partitions, rp)
	}
	req.Topics = append(req.Topics, reqTopic)
	raw, err := k.admin.Request(ctx, req)
	if err != nil {
		return nil, describeErr("kafka: list offsets", err)
	}
	resp, ok := raw.(*kmsg.ListOffsetsResponse)
	if !ok {
		return nil, errors.New("kafka: unexpected list offsets response")
	}
	out := make(map[int32]int64, len(parts))
	for _, t := range resp.Topics {
		if t.Topic != topic {
			continue
		}
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				continue
			}
			out[p.Partition] = p.Offset
		}
	}
	return out, nil
}

// Health checks that the broker answers.
func (k *Kafka) Health(ctx context.Context) error {
	if err := k.admin.Ping(ctx); err != nil {
		return describeErr("kafka: ping", err)
	}
	return nil
}

// Close closes the connection.
func (k *Kafka) Close() error {
	if k.admin != nil {
		k.admin.Close()
	}
	return nil
}

// kgoLogger adapts franz-go logging to slog.
type kgoLogger struct{ log *slog.Logger }

func (l kgoLogger) Level() kgo.LogLevel {
	if l.log == nil {
		return kgo.LogLevelNone
	}
	if l.log.Enabled(context.Background(), slog.LevelDebug) {
		return kgo.LogLevelDebug
	}
	return kgo.LogLevelWarn
}

func (l kgoLogger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	if l.log == nil {
		return
	}
	args := make([]any, 0, len(keyvals))
	for i := 0; i+1 < len(keyvals); i += 2 {
		key, _ := keyvals[i].(string)
		if key == "" {
			continue
		}
		args = append(args, key, keyvals[i+1])
	}
	switch level {
	case kgo.LogLevelError:
		l.log.Error(msg, args...)
	case kgo.LogLevelWarn:
		l.log.Warn(msg, args...)
	case kgo.LogLevelInfo:
		l.log.Info(msg, args...)
	default:
		l.log.Debug(msg, args...)
	}
}
