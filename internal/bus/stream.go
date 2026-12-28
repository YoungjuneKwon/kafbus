package bus

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// StreamConfig describes a continuous read of every topic that matches a
// pattern.
type StreamConfig struct {
	// Topics is a regular expression.
	Topics string
	// Group stores the read position. Without a group nothing is stored.
	Group string
	// Start is used when the group has no position yet: "latest", "earliest"
	// or a point in time.
	Start   string
	StartAt time.Time
}

// Record is one raw record of a stream.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Value     []byte
}

// Stream is a long-polling reader over all matching topics.
type Stream struct {
	k     *Kafka
	cl    *kgo.Client
	group string

	mu   sync.Mutex
	ends map[string]map[int32]int64
}

// Stream opens a reader. A group that never stored a position is first set to
// Start on every existing topic; a topic created later is read from its
// beginning, so its first message is not lost.
func (k *Kafka) Stream(ctx context.Context, c StreamConfig) (*Stream, error) {
	re, err := regexp.Compile(c.Topics)
	if err != nil {
		return nil, fmt.Errorf("kafka: topic pattern: %w", err)
	}
	opts, err := k.commonOpts()
	if err != nil {
		return nil, err
	}
	first := kgo.NewOffset().AtStart()
	at := int64(-2)
	switch {
	case !c.StartAt.IsZero():
		at = c.StartAt.UnixMilli()
		first = kgo.NewOffset().AfterMilli(at)
	case c.Start == "latest":
		at, first = -1, kgo.NewOffset().AtEnd()
	}
	opts = append(opts,
		kgo.ConsumeRegex(), kgo.ConsumeTopics(c.Topics),
		kgo.MetadataMaxAge(30*time.Second), kgo.FetchMaxWait(5*time.Second))
	if c.Group == "" {
		opts = append(opts, kgo.ConsumeResetOffset(first))
	} else {
		if err := k.baseline(ctx, re, c.Group, at); err != nil {
			return nil, err
		}
		opts = append(opts, kgo.ConsumerGroup(c.Group), kgo.DisableAutoCommit(),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, describeErr("kafka: consumer", err)
	}
	return &Stream{k: k, cl: cl, group: c.Group}, nil
}

// Topics lists the topics whose name matches.
func (k *Kafka) Topics(ctx context.Context, re *regexp.Regexp) ([]string, error) {
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = nil
	raw, err := k.admin.Request(ctx, req)
	if err != nil {
		return nil, describeErr("kafka: metadata", err)
	}
	var out []string
	for _, t := range raw.(*kmsg.MetadataResponse).Topics {
		if t.Topic != nil && t.ErrorCode == 0 && !t.IsInternal && re.MatchString(*t.Topic) {
			out = append(out, *t.Topic)
		}
	}
	return out, nil
}

// Pending returns the end position of every partition that holds records.
func (k *Kafka) Pending(ctx context.Context, topic string) (map[int32]int64, error) {
	ends, err := k.EndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	starts, err := k.listOffsets(ctx, topic, -2)
	if err != nil {
		return nil, err
	}
	for p, end := range ends {
		if starts[p] >= end {
			delete(ends, p) // empty, or everything has expired
		}
	}
	return ends, nil
}

func (k *Kafka) baseline(ctx context.Context, re *regexp.Regexp, group string, at int64) error {
	topics, err := k.Topics(ctx, re)
	if err != nil {
		return err
	}
	ends := map[string]map[int32]int64{}
	for _, t := range topics {
		if ends[t], err = k.EndOffsets(ctx, t); err != nil {
			return err
		}
		have, err := k.committed(ctx, group, t, ends[t])
		if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			return err
		}
		if len(have) > 0 {
			return nil
		}
	}
	for _, t := range topics {
		pos, err := k.listOffsets(ctx, t, at)
		if err != nil {
			return err
		}
		for p, o := range pos {
			if o < 0 { // nothing after the requested time
				pos[p] = ends[t][p]
			}
		}
		if err := k.commitDirect(ctx, group, t, pos); err != nil {
			return err
		}
	}
	return nil
}

// commitDirect stores positions without joining the group.
func (k *Kafka) commitDirect(ctx context.Context, group, topic string, pos map[int32]int64) error {
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group = group
	req.Generation = -1
	rt := kmsg.NewOffsetCommitRequestTopic()
	rt.Topic = topic
	for p, o := range pos {
		rp := kmsg.NewOffsetCommitRequestTopicPartition()
		rp.Partition, rp.Offset = p, o
		rt.Partitions = append(rt.Partitions, rp)
	}
	req.Topics = append(req.Topics, rt)
	raw, err := k.admin.Request(ctx, req)
	if err != nil {
		return describeErr("kafka: commit offsets", err)
	}
	for _, t := range raw.(*kmsg.OffsetCommitResponse).Topics {
		for _, p := range t.Partitions {
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				return describeErr("kafka: commit offsets", err)
			}
		}
	}
	return nil
}

// Poll waits for records. It is one long poll covering every topic.
func (s *Stream) Poll(ctx context.Context) ([]Record, error) {
	f := s.cl.PollRecords(ctx, 200)
	var err error
	for _, e := range f.Errors() {
		if !errors.Is(e.Err, context.Canceled) && !errors.Is(e.Err, context.DeadlineExceeded) {
			err = describeErr("kafka: fetch", e.Err)
		}
	}
	s.mu.Lock()
	f.EachPartition(func(p kgo.FetchTopicPartition) {
		if s.ends == nil {
			s.ends = map[string]map[int32]int64{}
		}
		if s.ends[p.Topic] == nil {
			s.ends[p.Topic] = map[int32]int64{}
		}
		s.ends[p.Topic][p.Partition] = max(s.ends[p.Topic][p.Partition], p.HighWatermark)
	})
	s.mu.Unlock()
	var out []Record
	f.EachRecord(func(r *kgo.Record) {
		out = append(out, Record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Value: r.Value})
	})
	return out, err
}

// End returns the end of a partition as of the last records read from it.
func (s *Stream) End(topic string, partition int32) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ends[topic][partition]
}

// Commit stores read positions.
func (s *Stream) Commit(ctx context.Context, pos map[string]map[int32]int64) error {
	if s.group == "" || len(pos) == 0 {
		return nil
	}
	req := map[string]map[int32]kgo.EpochOffset{}
	for t, parts := range pos {
		req[t] = map[int32]kgo.EpochOffset{}
		for p, o := range parts {
			req[t][p] = kgo.EpochOffset{Epoch: -1, Offset: o}
		}
	}
	var out error
	s.cl.CommitOffsetsSync(ctx, req, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		out = err
		if err == nil && resp != nil {
			for _, t := range resp.Topics {
				for _, p := range t.Partitions {
					if e := kerr.ErrorForCode(p.ErrorCode); e != nil {
						out = e
					}
				}
			}
		}
	})
	if out != nil {
		return describeErr("kafka: commit offsets", out)
	}
	return nil
}

// Close leaves the group and closes the connection.
func (s *Stream) Close() { s.cl.Close() }
