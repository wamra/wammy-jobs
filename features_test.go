package jobs

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestSettleTurnsABurstIntoOneRun(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	registerDefault(q)
	var id int64
	for range 10 {
		id = add(t, q, "task", e.task("edit", 0), Key("repo"), Settle(100*time.Millisecond))
	}
	if j := get(t, q, id); j.State != Queued {
		t.Fatal(j.State)
	}
	work(t, q)
	if n := len(lines(t, e.log, "start")); n != 1 {
		t.Fatalf("ran %d times", n)
	}
}

func TestSettleHasAMaximumWait(t *testing.T) {
	e := newEnv(t)
	now := time.Now()
	q := e.open(func(o *Options) { o.Now = func() time.Time { return now } })
	registerDefault(q)
	var runAt int64
	for range 5 {
		id := add(t, q, "task", task{}, Key("k"), Settle(time.Second), MaxWait(2500*time.Millisecond))
		q.db.QueryRow(`SELECT run_at FROM jobs WHERE id=?`, id).Scan(&runAt)
		now = now.Add(900 * time.Millisecond)
	}
	if got := fromMS(runAt).Sub(now.Add(-4500 * time.Millisecond)); got > 2501*time.Millisecond {
		t.Fatalf("waits %s", got)
	}
}

func TestPriorityAndChain(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	var order []string
	note := func(_ context.Context, r *Run[string]) error {
		order = append(order, r.Args)
		return nil
	}
	Handle(q, "low", note, Kind{})
	Handle(q, "high", note, Kind{Priority: 10, Then: "after"})
	Handle(q, "after", note, Kind{Priority: 20})
	add(t, q, "low", "low")
	add(t, q, "high", "high")
	work(t, q)
	if !slices.Equal(order, []string{"high", "high", "low"}) {
		t.Fatalf("order %v", order)
	}
}

func TestMissingChainedKindIsRefused(t *testing.T) {
	q := newEnv(t).open()
	Handle(q, "a", func(context.Context, *Run[int]) error { return nil }, Kind{Then: "b"})
	if err := q.Work(ctx, WorkOptions{}); !errors.Is(err, ErrUnknownKind) {
		t.Fatal(err)
	}
}

func TestRetryFailCancelAndPause(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	var calls atomic.Int32
	Handle(q, "bad", func(context.Context, *Run[int]) error { calls.Add(1); panic("boom") },
		Kind{MaxAttempts: 2, Backoff: func(int) time.Duration { return time.Millisecond }})
	id := add(t, q, "bad", 0)
	work(t, q)
	if j := get(t, q, id); j.State != Failed || calls.Load() != 2 || outcomes(t, q, id) != "retry,failed" {
		t.Fatalf("%s %d %s", j.State, calls.Load(), outcomes(t, q, id))
	}
	if err := q.Pause(ctx, "bad"); err != nil {
		t.Fatal(err)
	}
	if err := q.Retry(ctx, id); err != nil {
		t.Fatal(err)
	}
	work(t, q)
	if calls.Load() != 2 {
		t.Fatal("a paused kind ran")
	}
	if err := q.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := q.Cancel(ctx, id); !errors.Is(err, ErrState) {
		t.Fatal(err)
	}
	if err := q.Cancel(ctx, 999); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestCancelRunningAndProgress(t *testing.T) {
	q := newEnv(t).open()
	started := make(chan struct{})
	Handle(q, "long", func(c context.Context, r *Run[int]) error {
		r.Progress(3, 10)
		close(started)
		<-c.Done()
		return c.Err()
	}, Kind{})
	id := add(t, q, "long", 0)
	finished := make(chan error)
	go func() { finished <- q.Work(ctx, WorkOptions{}) }()
	<-started
	if j := get(t, q, id); j.ProgressDone != 3 || j.ProgressTotal != 10 {
		t.Fatalf("%+v", j)
	}
	if err := q.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if j := get(t, q, id); j.State != Cancelled {
		t.Fatal(j.State)
	}
}

func TestRateLimit(t *testing.T) {
	q := newEnv(t).open()
	var starts []time.Time
	Handle(q, "a", func(context.Context, *Run[int]) error { starts = append(starts, time.Now()); return nil }, Kind{Limit: "api"})
	if err := q.SetLimit(ctx, "api", Limit{Every: 150 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		add(t, q, "a", i)
	}
	work(t, q)
	if len(starts) != 3 || starts[2].Sub(starts[0]) < 280*time.Millisecond {
		t.Fatalf("starts %v", starts)
	}
}

func TestHistoryAndQueueList(t *testing.T) {
	e := newEnv(t)
	now := time.Now()
	q := e.open(func(o *Options) { o.Owner = "demo"; o.Now = func() time.Time { return now } })
	registerDefault(q)
	id := add(t, q, "task", e.task("a", 0))
	work(t, q)
	now = now.Add(15 * 24 * time.Hour)
	work(t, q)
	if _, err := q.Get(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old job kept: %v", err)
	}
	list, err := Queues(ctx, testOptions(e.dir).MachineDir)
	if err != nil || len(list) != 1 || list[0].Owner != "demo" || list[0].Path != e.path {
		t.Fatal(list, err)
	}
}
