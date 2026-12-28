package e2e

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestRoute runs the real binary against a Kafka protocol broker: baseline,
// delivery, restart without repetition, a topic created later and a dry run.
func TestRoute(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, topic), kfake.AllowAutoTopicCreation(), kfake.DefaultNumPartitions(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.AllowAutoTopicCreation())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	send := func(to, id string) {
		t.Helper()
		v := fmt.Sprintf(`{"id":%q,"from":"bob.x","to":["alice.x"],"kind":"request","text":"%s","thread_id":"t-%s","in_reply_to":null}`, id, id, id)
		if err := producer.ProduceSync(context.Background(), &kgo.Record{Topic: to, Key: []byte(id), Value: []byte(v)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	out := filepath.Join(dir, "out")
	rules := filepath.Join(dir, "rules.yaml")
	if err := os.WriteFile(rules, []byte(`version: 1
rules:
  - name: log
    when: {endpoint: alice.x}
    do:
      - file: {path: "`+out+`", format: "{{.id}}"}
      - reply: {text: "seen {{.id}}"}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	var logs safeBuffer
	command := func(args ...string) *exec.Cmd {
		c := exec.Command(binaryPath, append([]string{"route", "run", "--rules", rules, "--state-dir", filepath.Join(dir, "state"),
			"--claude-home", dir, "--kafka-sasl-mechanism", "NONE", "--kafka-bootstrap", strings.Join(cluster.ListenAddrs(), ",")}, args...)...)
		c.Stderr = &logs
		return c
	}
	written := func() string { b, _ := os.ReadFile(out); return strings.Join(strings.Fields(string(b)), ",") }
	waitFor := func(want string) {
		t.Helper()
		for end := time.Now().Add(60 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			if written() == want {
				return
			}
		}
		t.Fatalf("got %q, want %q\n%s", written(), want, logs.String())
	}
	start := func() func() {
		before := strings.Count(logs.String(), "route started")
		c := command()
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		for end := time.Now().Add(20 * time.Second); strings.Count(logs.String(), "route started") == before && time.Now().Before(end); {
			time.Sleep(20 * time.Millisecond)
		}
		return func() {
			_ = c.Process.Signal(syscall.SIGTERM)
			if err := c.Wait(); err != nil {
				t.Fatalf("exit: %v\n%s", err, logs.String())
			}
		}
	}
	send(topic, "before") // older than the router: never handled
	stop := start()
	send(topic, "m1")
	waitFor("m1")
	second := command()
	if second.Run() == nil {
		t.Error("two routers share one ledger")
	}
	status := func() (string, error) {
		b, err := exec.Command(binaryPath, "route", "status", "--state-dir", filepath.Join(dir, "state")).CombinedOutput()
		return string(b), err
	}
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if s, err := status(); err == nil && strings.Contains(s, "1 handled, 0 failed") && strings.Contains(s, "0 behind") {
			break
		} else if time.Now().After(end) {
			t.Fatalf("status: %v\n%s", err, s)
		}
	}
	stop()
	if s, err := status(); err == nil || !strings.HasPrefix(s, "stopped") {
		t.Errorf("status after the stop: %v\n%s", err, s)
	}
	send(topic, "m2") // sent while the router is down
	stop = start()
	waitFor("m1,m2")
	send("kafbus.later", "m3") // first message of a new topic
	waitFor("m1,m2,m3")
	stop()

	var plan bytes.Buffer
	dry := command("--dry-run", "--start", "earliest", "--until-end")
	dry.Stdout = &plan
	if err := dry.Run(); err != nil {
		t.Fatalf("dry run: %v\n%s", err, logs.String())
	}
	if n := strings.Count(plan.String(), `"action":"file"`); n != 4 || written() != "m1,m2,m3" {
		t.Errorf("dry run planned %d, file %q\n%s", n, written(), plan.String())
	}
}
