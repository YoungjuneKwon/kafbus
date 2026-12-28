package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Received is a message together with the Kafka position it was read from.
type Received struct {
	Message   Message
	Topic     string
	Partition int32
	Offset    int64
}

// FetchRequest describes one read from the bus.
type FetchRequest struct {
	// Group is the consumer group that holds the read position.
	Group string
	// Topic is the topic to read.
	Topic string
	// Max bounds the number of returned messages.
	Max int
	// Wait bounds how long the call may block waiting for messages.
	Wait time.Duration
	// Blocking keeps the call open until a matching message arrives or Wait
	// expires. Otherwise the call returns as soon as it has read everything
	// that was on the topic when it started.
	Blocking bool
	// Ack commits the read position of every record consumed by this call.
	Ack bool
	// Match filters messages; nil accepts everything.
	Match func(Message) bool
	// StartLatest starts at the end of the topic when the group has no
	// committed offset.
	StartLatest bool
}

// Bus is the message bus used by the gateway.
type Bus interface {
	// Publish writes one message, keyed by thread id.
	Publish(ctx context.Context, topic string, msg *Message) error
	// Fetch reads messages for a consumer group.
	Fetch(ctx context.Context, req FetchRequest) ([]Received, error)
	// Commit stores read positions for a consumer group.
	Commit(ctx context.Context, group, topic string, offsets map[int32]int64) error
	// EndOffsets returns the next offset of every partition of a topic.
	EndOffsets(ctx context.Context, topic string) (map[int32]int64, error)
	// Partitions returns the partitions of a topic.
	Partitions(ctx context.Context, topic string) ([]int32, error)
	// Health checks connectivity.
	Health(ctx context.Context) error
	// Close releases resources.
	Close() error
}

// ErrBrokerUnavailable marks a failure to talk to the broker.
var ErrBrokerUnavailable = errors.New("message bus unavailable")

// MarshalMessage encodes a message for the wire.
func MarshalMessage(msg *Message) ([]byte, error) {
	if err := msg.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(msg)
}

// UnmarshalMessage decodes a message from the wire.
func UnmarshalMessage(data []byte) (Message, error) {
	var msg Message
	if err := json.Unmarshal(data, &msg); err != nil {
		return Message{}, err
	}
	if err := msg.Validate(); err != nil {
		return Message{}, err
	}
	return msg, nil
}

// LogUnavailable logs a broker failure without leaking secrets.
func LogUnavailable(log *slog.Logger, err error) {
	if log == nil {
		return
	}
	log.Error("message bus request failed", "error", err.Error())
}

// GroupFor builds the consumer group name of an endpoint.
func GroupFor(prefix, endpoint string) string {
	if prefix == "" {
		prefix = "ai-bus-"
	}
	return prefix + endpoint
}

// Ensure the interface is implemented at compile time.
var _ Bus = (*Kafka)(nil)

// durationOrDefault keeps a non-negative wait.
func durationOrDefault(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	return d
}

// describeErr wraps a bus error so callers can classify it.
func describeErr(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", op, err)
}
