package bus

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

// Every inbox call must return the full unread backlog of every partition well
// inside the poll window, also right after another call of the same endpoint.
func TestFetchReturnsWholeBacklogQuickly(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(6, "bus"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	k, err := NewKafka(KafkaConfig{Brokers: cluster.ListenAddrs(), Mechanism: "NONE"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	ctx := context.Background()
	send := func(thread string) {
		t.Helper()
		m := &Message{To: []string{"bob"}, Text: "hi", ThreadID: thread}
		m.Normalize("alice", time.Now())
		if err := k.Publish(ctx, "bus", m); err != nil {
			t.Fatal(err)
		}
	}
	read := func(ack, blocking bool, wait time.Duration) (int, time.Duration) {
		t.Helper()
		started := time.Now()
		got, err := k.Fetch(ctx, FetchRequest{Group: "g.bob", Topic: "bus", Wait: wait, Ack: ack, Blocking: blocking,
			Match: func(m Message) bool { return m.AddressedTo("bob") }})
		if err != nil {
			t.Fatal(err)
		}
		return len(got), time.Since(started)
	}
	for _, thread := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		send(thread)
	}
	for i := 0; i < 3; i++ {
		if n, took := read(false, false, 5*time.Second); n != 8 || took > 2*time.Second {
			t.Fatalf("read %d: got %d messages in %s, want 8 quickly", i, n, took)
		}
	}
	if n, _ := read(true, false, 5*time.Second); n != 8 {
		t.Fatalf("ack read: got %d, want 8", n)
	}
	if n, took := read(false, false, 5*time.Second); n != 0 || took > 2*time.Second {
		t.Fatalf("after ack: got %d in %s, want 0 quickly", n, took)
	}
	if n, took := read(false, true, time.Second); n != 0 || took < 900*time.Millisecond {
		t.Fatalf("blocking read on an empty inbox: got %d in %s", n, took)
	}
	go func() { time.Sleep(300 * time.Millisecond); send("late") }()
	if n, took := read(false, true, 5*time.Second); n != 1 || took > 3*time.Second {
		t.Fatalf("blocking read: got %d in %s, want the late message", n, took)
	}
}
