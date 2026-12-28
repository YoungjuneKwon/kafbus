package route

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/YoungjuneKwon/kafbus/internal/bus"
)

// Source delivers records and stores the read position.
type Source interface {
	Poll(ctx context.Context) ([]bus.Record, error)
	Commit(ctx context.Context, pos map[string]map[int32]int64) error
}

// Engine is one event loop. The loop alone decides: it matches rules, queues
// work and tracks positions. The work itself runs beside it and only waits for
// other programs, so a slow answer never blocks receiving.
type Engine struct {
	Source   Source
	Publish  func(ctx context.Context, topic string, m *bus.Message) error
	Led      *Ledger
	Claude   *Claude
	Opencode *Opencode
	StateDir string
	Log      *slog.Logger
	// Load reads the rules; Changed tells whether they differ from the last
	// load. Together they allow rule changes without a restart.
	Load     func() ([]*Rule, error)
	Changed  func() bool
	Reload   <-chan struct{}
	Grace    time.Duration
	MaxQueue int
	// MaxAgents bounds the deliveries to AI sessions that run at once; 0 is
	// unlimited.
	MaxAgents int

	// Version is shown by the status command.
	Version string

	// DryRun prints decisions to Plan and has no effects.
	DryRun bool
	Plan   io.Writer
	// Until ends the engine once every partition reached this position.
	Until map[string]map[int32]int64

	dbs      databases
	locks    keyLock
	stopping chan struct{}
	scan     sync.Mutex
	planMu   sync.Mutex

	rules    []*Rule
	lanes    map[string][]*job
	active   map[string]bool // run keys that are queued or running
	claims   map[string]bool // once values in progress
	parts    map[string]map[int32]*partition
	inFlight int

	status     Status
	lastStatus string
	written    time.Time
}

type job struct {
	run  *run
	lane string
	once string
	part *partition
	off  int64
	err  error
	from time.Time // start of the work
}

// partition tracks which offsets are still being worked on.
type partition struct {
	next    int64 // after the last offset seen
	open    map[int64]int
	stored  int64
	hasNext bool
}

// position is the first offset that is not finished.
func (p *partition) position() int64 {
	pos := p.next
	for o := range p.open {
		pos = min(pos, o)
	}
	return pos
}

// keyLock hands out a number of slots per key.
type keyLock struct {
	mu sync.Mutex
	m  map[string]chan struct{}
}

func (k *keyLock) lock(ctx context.Context, stopping <-chan struct{}, key string, slots int) (func(), error) {
	k.mu.Lock()
	if k.m == nil {
		k.m = map[string]chan struct{}{}
	}
	ch := k.m[key]
	if ch == nil {
		ch = make(chan struct{}, slots)
		k.m[key] = ch
	}
	k.mu.Unlock()
	select {
	case ch <- struct{}{}:
		return func() { <-ch }, nil
	case <-ctx.Done():
	case <-stopping:
	}
	return nil, errShutdown
}

// turn waits until a session is free and an agent slot is available.
func (e *Engine) turn(ctx context.Context, session string) (func(), error) {
	unlock, err := e.locks.lock(ctx, e.stopping, session, 1)
	if err != nil || e.MaxAgents <= 0 {
		return unlock, err
	}
	release, err := e.locks.lock(ctx, e.stopping, "agents", e.MaxAgents)
	if err != nil {
		unlock()
		return nil, err
	}
	return func() { release(); unlock() }, nil
}

func (e *Engine) refresh(ctx context.Context) error {
	e.scan.Lock()
	defer e.scan.Unlock()
	return e.Claude.Refresh(ctx)
}

func (e *Engine) printPlan(s string) {
	e.planMu.Lock()
	defer e.planMu.Unlock()
	fmt.Fprintln(e.Plan, s)
}

// Run works until ctx ends.
func (e *Engine) Run(ctx context.Context) error {
	var err error
	if e.rules, err = e.Load(); err != nil {
		return err
	}
	if e.MaxQueue <= 0 {
		e.MaxQueue = 1000
	}
	e.lanes, e.active, e.claims = map[string][]*job{}, map[string]bool{}, map[string]bool{}
	e.parts, e.stopping = map[string]map[int32]*partition{}, make(chan struct{})

	work, stopWork := context.WithCancel(context.Background())
	defer stopWork()
	pollCtx, stopPoll := context.WithCancel(ctx)
	defer stopPoll()
	fetched, done := make(chan []bus.Record), make(chan *job)
	go e.fetch(pollCtx, fetched)

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	e.status = Status{PID: os.Getpid(), Version: e.Version, Started: time.Now(), RulesLoaded: time.Now()}
	e.saveStatus(true)
	e.Log.Info("route started", "rules", len(e.rules), "dry_run", e.DryRun)
	stop := ctx.Done()
	var deadline <-chan time.Time
	for {
		in := fetched
		if e.inFlight >= e.MaxQueue || stop == nil {
			in = nil // no more intake for now
		}
		select {
		case recs := <-in:
			for _, r := range recs {
				if err := e.accept(work, r, done); err != nil {
					return err
				}
			}
		case j := <-done:
			if err := e.finish(work, j, done, stop != nil); err != nil {
				return err
			}
		case <-e.Reload:
			e.reload()
		case <-tick.C:
			if e.Changed != nil && e.Changed() {
				e.reload()
			}
			if e.Until != nil && e.inFlight == 0 && e.reached() {
				return nil
			}
			e.commit(ctx)
			e.saveStatus(false)
		case <-stop:
			stop = nil
			close(e.stopping)
			deadline = time.After(e.Grace)
			e.Log.Info("route stopping", "running", len(e.lanes))
		case <-deadline:
			stopWork()
		}
		if stop == nil && len(e.lanes) == 0 {
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			e.commit(cctx)
			e.saveStatus(true)
			e.Log.Info("route stopped")
			return nil
		}
	}
}

func (e *Engine) fetch(ctx context.Context, out chan<- []bus.Record) {
	for ctx.Err() == nil {
		recs, err := e.Source.Poll(ctx)
		if err != nil {
			e.Log.Error("receiving failed", "error", err.Error())
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
		if len(recs) > 0 {
			select {
			case out <- recs:
			case <-ctx.Done():
			}
		}
	}
}

// reload swaps the rules for messages that arrive from now on. Work in
// progress keeps the rule it started with; a broken file changes nothing.
func (e *Engine) reload() {
	rules, err := e.Load()
	if err != nil {
		e.Log.Error("rules not reloaded, the previous ones stay active", "error", err.Error())
		e.status.RulesError = err.Error()
		return
	}
	e.rules = rules
	e.status.RulesLoaded, e.status.RulesError = time.Now(), ""
	e.Log.Info("rules reloaded", "rules", len(rules))
}

func (e *Engine) reached() bool {
	for t, parts := range e.Until {
		for p, end := range parts {
			if end > 0 && (e.parts[t] == nil || e.parts[t][p] == nil || e.parts[t][p].next < end) {
				return false
			}
		}
	}
	return true
}

func (e *Engine) accept(ctx context.Context, r bus.Record, done chan<- *job) error {
	if e.parts[r.Topic] == nil {
		e.parts[r.Topic] = map[int32]*partition{}
	}
	p := e.parts[r.Topic][r.Partition]
	if p == nil {
		p = &partition{open: map[int64]int{}, stored: r.Offset}
		e.parts[r.Topic][r.Partition] = p
	}
	if p.hasNext && r.Offset < p.next {
		return nil // read again after a rebalance
	}
	p.next, p.hasNext = r.Offset+1, true

	msg, err := bus.UnmarshalMessage(r.Value)
	if err != nil {
		e.Log.Warn("skipping undecodable message", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "error", err.Error())
		return nil
	}
	id := msg.From + "/" + msg.ID
	if msg.ID == "" {
		id = fmt.Sprintf("%s/%d/%d", r.Topic, r.Partition, r.Offset)
	}
	for _, rule := range e.rules {
		if !rule.When.matches(&msg, r.Topic, nil) {
			continue
		}
		for _, target := range rule.targets(&msg) {
			j := &job{part: p, off: r.Offset, run: &run{e: e, rule: rule, msg: &msg, raw: r.Value, topic: r.Topic,
				target: target, key: rule.Name + "|" + target + "|" + id}}
			if err := e.enqueue(ctx, j, done); err != nil {
				return err
			}
		}
		if rule.Stop {
			break
		}
	}
	return nil
}

func (e *Engine) enqueue(ctx context.Context, j *job, done chan<- *job) error {
	r := j.run
	handled := e.active[r.key]
	if !handled && !e.DryRun {
		var err error
		if handled, err = e.Led.runDone(r.key); err != nil {
			return err
		}
	}
	if handled {
		e.Log.Info("already handled", "rule", r.rule.Name, "id", r.msg.ID, "from", r.msg.From)
		return nil
	}
	if l := r.rule.Limit; l != nil {
		by := r.msg.ThreadID
		if l.By != nil {
			var err error
			if by, err = l.By.render(r.env()); err != nil {
				return fmt.Errorf("rule %q: limit: %w", r.rule.Name, err)
			}
		}
		if by == "" {
			by = r.msg.From
		}
		ok, err := e.Led.allow(r.rule.Name+"|"+r.target+"|"+by, r.key, l.Max, time.Duration(l.Per), !e.DryRun)
		if err != nil {
			return err
		}
		if !ok {
			e.status.Limited++
			e.Log.Warn("limit reached, not handled", "rule", r.rule.Name, "id", r.msg.ID, "from", r.msg.From, "by", by, "max", l.Max)
			if e.DryRun {
				return nil
			}
			return e.Led.finishRun(r.key, "limited")
		}
	}
	if r.rule.OncePer != nil {
		v, err := r.rule.OncePer.render(r.env())
		if err != nil {
			return fmt.Errorf("rule %q: once_per: %w", r.rule.Name, err)
		}
		j.once = r.rule.Name + "\x00" + v
		for _, s := range r.rule.OnceSeed {
			if s == v {
				return nil
			}
		}
		seen, err := e.Led.onceSeen(r.rule.Name, v)
		if err != nil {
			return err
		}
		if seen || e.claims[j.once] {
			return nil
		}
		e.claims[j.once] = true
	}
	j.lane = r.rule.Name + "/" + r.target
	if r.rule.Lane != nil {
		v, err := r.rule.Lane.render(r.env())
		if err != nil {
			return fmt.Errorf("rule %q: lane: %w", r.rule.Name, err)
		}
		j.lane = v
	}
	e.active[r.key] = true
	j.part.open[j.off]++
	e.inFlight++
	q, busy := e.lanes[j.lane]
	e.lanes[j.lane] = append(q, j)
	if !busy {
		j.from = time.Now()
		go e.work(ctx, j, done)
	}
	return nil
}

func (e *Engine) work(ctx context.Context, j *job, done chan<- *job) {
	r := j.run
	if n := r.rule.Concurrency; n > 0 {
		release, err := e.locks.lock(ctx, e.stopping, fmt.Sprintf("rule:%s:%d", r.rule.Name, n), n)
		if err != nil {
			j.err = err
			done <- j
			return
		}
		defer release()
	}
	env := r.env()
	_, err := r.sequence(ctx, r.rule.Do, "do", env)
	if err != nil && !errors.Is(err, errShutdown) {
		e.Log.Error("rule failed", "rule", r.rule.Name, "id", r.msg.ID, "from", r.msg.From, "error", err.Error())
		if len(r.rule.OnError) > 0 {
			if _, herr := r.sequence(ctx, r.rule.OnError, "on_error", with(env, "error", err.Error())); herr != nil {
				err = herr
				if !errors.Is(herr, errShutdown) {
					e.Log.Error("on_error failed", "rule", r.rule.Name, "id", r.msg.ID, "error", herr.Error())
				}
			}
		}
	}
	j.err = err
	done <- j
}

func (e *Engine) finish(ctx context.Context, j *job, done chan<- *job, more bool) error {
	r := j.run
	e.inFlight--
	delete(e.active, r.key)
	if !errors.Is(j.err, errShutdown) {
		e.status.Handled++
		if j.err != nil {
			e.status.Failed++
			e.status.LastFailure = &Failure{At: time.Now(), Rule: r.rule.Name, ID: r.msg.ID, From: r.msg.From, Error: tail(j.err.Error(), 500)}
		}
		if !e.DryRun {
			status := stOK
			if j.err != nil {
				status = stFailed
			}
			if j.once != "" && j.err == nil {
				v := j.once[len(r.rule.Name)+1:]
				if err := e.Led.setOnce(r.rule.Name, v); err != nil {
					return err
				}
			}
			// Without this entry the message could be handled twice, so a
			// ledger that cannot be written stops the engine.
			if err := e.Led.finishRun(r.key, status); err != nil {
				return err
			}
		}
		if j.part.open[j.off]--; j.part.open[j.off] <= 0 {
			delete(j.part.open, j.off)
		}
		if j.once != "" && (!e.DryRun || j.err != nil) {
			delete(e.claims, j.once)
		}
	}
	q := e.lanes[j.lane][1:]
	if len(q) == 0 || !more {
		delete(e.lanes, j.lane)
		return nil
	}
	e.lanes[j.lane] = q
	q[0].from = time.Now()
	go e.work(ctx, q[0], done)
	return nil
}

func (e *Engine) commit(ctx context.Context) {
	if e.DryRun {
		return
	}
	pos := map[string]map[int32]int64{}
	for t, parts := range e.parts {
		for n, p := range parts {
			if at := p.position(); at > p.stored {
				if pos[t] == nil {
					pos[t] = map[int32]int64{}
				}
				pos[t][n] = at
			}
		}
	}
	if len(pos) == 0 {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := e.Source.Commit(cctx, pos); err != nil {
		e.Log.Warn("storing the read position failed, will retry", "error", err.Error())
		return
	}
	for t, parts := range pos {
		for n, at := range parts {
			e.parts[t][n].stored = at
		}
	}
}
