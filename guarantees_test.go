package jobs

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var ctx = context.Background()

// 1. Fifty processes add the same job at once: exactly one is queued.
func TestConcurrentAddsMergeIntoOne(t *testing.T) {
	e := newEnv(t)
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if out, err := helperCmd("add", e.dir, e.path, "3").CombinedOutput(); err != nil {
				t.Errorf("add: %v: %s", err, out)
			}
		}()
	}
	wg.Wait()
	list, err := e.open().Jobs(ctx, Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].State != Queued {
		t.Fatalf("want one queued job, got %+v", list)
	}
}

// 2. Twenty workers at once: no job is claimed twice.
func TestNoJobClaimedTwice(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	registerDefault(q)
	const n = 200
	for i := range n {
		add(t, q, "task", e.task(fmt.Sprint(i), 2))
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if out, err := helperCmd("work", e.dir, e.path).CombinedOutput(); err != nil {
				t.Errorf("work: %v: %s", err, out)
			}
		}()
	}
	wg.Wait()
	started := lines(t, e.log, "start ")
	slices.Sort(started)
	if len(started) != n || len(slices.Compact(started)) != n {
		t.Fatalf("want %d distinct starts, got %d", n, len(started))
	}
	done, _ := q.Jobs(ctx, Filter{States: []State{Done}, Limit: n + 1})
	if len(done) != n {
		t.Fatalf("want %d done, got %d", n, len(done))
	}
}

// 3. A worker killed at every step: the job is always found again and no
// finished work is lost.
func TestWorkerKilledAtEveryStep(t *testing.T) {
	for _, step := range []string{"registered", "limit", "claimed", "ran", "recording", "recorded", "leaving"} {
		t.Run(step, func(t *testing.T) {
			e := newEnv(t)
			q := e.open()
			registerDefault(q)
			id := add(t, q, "model", e.task("a", 1))
			cmd := helperCmd("work", e.dir, e.path)
			cmd.Env = append(os.Environ(), "CRASH_AT="+step)
			if out, err := cmd.CombinedOutput(); err == nil || cmd.ProcessState.ExitCode() != 3 {
				t.Fatalf("worker did not crash at %s: %v: %s", step, err, out)
			}
			work(t, q)
			if j := get(t, q, id); j.State != Done {
				t.Fatalf("state %s after a crash at %s (%s)", j.State, step, j.Error)
			}
			ends := len(lines(t, e.log, "end "))
			want := 1
			if step == "ran" || step == "recording" {
				want = 2 // the result was never written, so it runs again
			}
			if ends != want {
				t.Fatalf("handler finished %d times, want %d", ends, want)
			}
		})
	}
}

func TestJobThatKillsItsWorkerGivesUp(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	registerDefault(q)
	id := add(t, q, "task", e.task("a", 0))
	for range 5 {
		cmd := helperCmd("work", e.dir, e.path)
		cmd.Env = append(os.Environ(), "CRASH_AT=ran")
		cmd.Run()
	}
	work(t, q)
	if j := get(t, q, id); j.State != Failed || j.Attempts != 5 {
		t.Fatalf("got %s after %d attempts", j.State, j.Attempts)
	}
}

// 4. A job added as the last worker leaves still runs.
func TestJobAddedWhileWorkerLeaves(t *testing.T) {
	e := newEnv(t)
	q := e.open(func(o *Options) { o.Spawn = helperCmd("work", e.dir, e.path).Args })
	registerDefault(q)
	const n = 60
	for i := range n {
		add(t, q, "task", e.task(fmt.Sprint(i), 0))
		// Around the helper's Linger and Poll, to hit the moment it leaves.
		time.Sleep(time.Duration(rand.IntN(40)) * time.Millisecond)
	}
	eventually(t, "every job done", func() bool {
		done, err := q.Jobs(ctx, Filter{States: []State{Done}})
		return err == nil && len(done) == n
	})
}

// 5. An old run that reports after a retry started is refused.
func TestStaleRunIsRefused(t *testing.T) {
	e := newEnv(t)
	a, b := e.open(), e.open()
	release, running := make(chan struct{}), make(chan struct{})
	var saveErr error
	Handle(a, "task", func(_ context.Context, r *Run[task]) error {
		close(running)
		<-release
		saveErr = r.Save(ctx, "old")
		return errors.New("old result")
	}, Kind{})
	Handle(b, "task", func(context.Context, *Run[task]) error { return nil }, Kind{})
	id := add(t, a, "task", task{})
	finished := make(chan error)
	go func() { finished <- a.Work(ctx, WorkOptions{}) }()
	<-running
	// As if the first worker had been judged dead.
	if _, err := b.db.Exec(`DELETE FROM workers`); err != nil {
		t.Fatal(err)
	}
	work(t, b)
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if !errors.Is(saveErr, ErrLost) {
		t.Fatalf("Save from the old run: %v", saveErr)
	}
	if j := get(t, b, id); j.State != Done || j.Error == "old result" {
		t.Fatalf("got %s %q", j.State, j.Error)
	}
}

// 6. A stop request does not use an attempt, and neither does Wait.
func TestStopAndWaitKeepTheAttempt(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	var calls atomic.Int32
	Handle(q, "task", func(c context.Context, r *Run[task]) error {
		switch calls.Add(1) {
		case 1:
			<-c.Done()
			return c.Err()
		case 2:
			return Wait(errors.New("server is down"), time.Millisecond)
		}
		return nil
	}, Kind{MaxAttempts: 1})
	id := add(t, q, "task", task{})
	stop, cancel := context.WithCancel(ctx)
	finished := make(chan error)
	go func() { finished <- q.Work(stop, WorkOptions{}) }()
	eventually(t, "the job to start", func() bool { return calls.Load() == 1 })
	cancel()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if j := get(t, q, id); j.State != Queued || j.Attempts != 0 {
		t.Fatalf("after stop: %s, %d attempts", j.State, j.Attempts)
	}
	work(t, q)
	if j := get(t, q, id); j.State != Done || j.Attempts != 1 {
		t.Fatalf("got %s, %d attempts (%s)", j.State, j.Attempts, j.Error)
	}
	if got := outcomes(t, q, id); got != "stopped,waiting,done" {
		t.Fatalf("outcomes %s", got)
	}
}

// 7. A failed job and a duplicate due together: exactly one runs.
func TestRetryMergesWithQueuedDuplicate(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	var mu sync.Mutex
	var seen []string
	Handle(q, "task", func(c context.Context, r *Run[task]) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, r.Args.Name)
		if len(seen) == 1 {
			if _, merged, err := q.Add(c, "task", task{Name: "new"}, Key("k")); err != nil || merged {
				return Permanent(fmt.Errorf("add during a run: merged=%v %v", merged, err))
			}
			return errors.New("boom")
		}
		return nil
	}, Kind{Backoff: func(int) time.Duration { return time.Millisecond }})
	id := add(t, q, "task", task{Name: "old"}, Key("k"))
	work(t, q)
	if !slices.Equal(seen, []string{"old", "new"}) {
		t.Fatalf("ran %v", seen)
	}
	list, _ := q.Jobs(ctx, Filter{})
	if len(list) != 1 || list[0].ID != id || list[0].State != Done || list[0].Attempts != 2 {
		t.Fatalf("got %+v", list)
	}
}

// 8. The holder of a model limit is killed: the next in line gets it.
func TestLimitFreedWhenHolderDies(t *testing.T) {
	e := newEnv(t)
	a, b := e.open(), e.openAt(filepath.Join(e.dir, "other.db"))
	registerDefault(a)
	registerDefault(b)
	hang := filepath.Join(e.dir, "hang")
	os.WriteFile(hang, nil, 0o600)
	add(t, a, "model", task{Log: e.log, Name: "holder", Hang: hang})
	add(t, b, "model", e.task("next", 0))
	holder := start(t, helperCmd("work", e.dir, e.path))
	eventually(t, "the holder to start", func() bool { return len(lines(t, e.log, "start holder")) == 1 })
	finished := make(chan error)
	go func() { finished <- b.Work(ctx, WorkOptions{}) }()
	time.Sleep(200 * time.Millisecond)
	if len(lines(t, e.log, "start next")) != 0 {
		t.Fatal("two jobs held a limit of one")
	}
	holder.Process.Kill()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the limit was never freed")
	}
	if len(lines(t, e.log, "end next")) != 1 {
		t.Fatal("the next job did not run")
	}
}

// 9. A long job gives way to more urgent work and still finishes while that
// work keeps arriving.
func TestGiveWayWithoutStarving(t *testing.T) {
	for _, shared := range []bool{true, false} {
		name := map[bool]string{true: "same queue", false: "another queue"}[shared]
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			fast := func(o *Options) { o.AgingStep = 20 * time.Millisecond }
			q := e.open(fast)
			other := q
			if !shared {
				other = e.openAt(filepath.Join(e.dir, "other.db"), fast)
			}
			var embeds, between atomic.Int32
			var next atomic.Int32
			embed := func(context.Context, *Run[int]) error {
				embeds.Add(1)
				time.Sleep(5 * time.Millisecond)
				return nil
			}
			summarize := func(c context.Context, r *Run[int]) error {
				var item int
				if _, err := r.Load(c, &item); err != nil {
					return err
				}
				if item > 0 && embeds.Load() > 0 {
					between.Add(1)
				}
				for ; item < 40; item++ {
					if r.ShouldGiveWay() {
						if err := r.Save(c, item); err != nil {
							return err
						}
						return r.GiveWay()
					}
					time.Sleep(5 * time.Millisecond)
					next.Store(int32(item + 1))
				}
				return nil
			}
			Handle(q, "summarize", summarize, Kind{Limit: "model"})
			Handle(other, "embed", embed, Kind{Limit: "model", Priority: 10})
			id := add(t, q, "summarize", 0)
			stop, cancel := context.WithCancel(ctx)
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for stop.Err() == nil && next.Load() == 0 {
					time.Sleep(time.Millisecond)
				}
				// Never idle, without a backlog that grows for ever: two embeddings
				// are always queued or running.
				for i := 0; stop.Err() == nil; i++ {
					if busy, err := other.Jobs(stop, Filter{Kind: "embed", States: []State{Queued, Running}}); err == nil && len(busy) < 2 {
						other.Add(stop, "embed", i)
					}
					time.Sleep(2 * time.Millisecond)
				}
			}()
			workers := []*Queue{q}
			if !shared {
				workers = append(workers, other)
			}
			for _, w := range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for stop.Err() == nil {
						if err := w.Work(stop, WorkOptions{}); err != nil {
							t.Error(err)
							return
						}
						time.Sleep(time.Millisecond)
					}
				}()
			}
			eventually(t, "summarize to finish", func() bool { return get(t, q, id).State == Done })
			cancel()
			wg.Wait()
			if got := outcomes(t, q, id); !strings.Contains(got, "gave way") {
				t.Fatalf("never gave way: %s", got)
			}
			if between.Load() == 0 {
				t.Fatal("no embedding ran while summarize stood aside")
			}
			if j := get(t, q, id); j.Attempts != 1 {
				t.Fatalf("giving way used attempts: %d", j.Attempts)
			}
		})
	}
}

// 10. The clock jumps or the machine sleeps mid-job: nothing runs twice.
func TestClockJumps(t *testing.T) {
	e := newEnv(t)
	var offset atomic.Int64
	clock := func(o *Options) {
		o.Now = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	}
	a, b := e.open(clock), e.open(clock)
	registerDefault(a)
	registerDefault(b)
	hang := filepath.Join(e.dir, "hang")
	os.WriteFile(hang, nil, 0o600)
	id := add(t, a, "task", task{Log: e.log, Name: "a", Hang: hang})
	finished := make(chan error)
	go func() { finished <- a.Work(ctx, WorkOptions{}) }()
	eventually(t, "start", func() bool { return len(lines(t, e.log, "start")) == 1 })
	for _, jump := range []time.Duration{48 * time.Hour, -96 * time.Hour, 24 * 365 * time.Hour} {
		offset.Store(int64(jump))
		work(t, b)
	}
	offset.Store(0)
	os.Remove(hang)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if n := len(lines(t, e.log, "start")); n != 1 {
		t.Fatalf("ran %d times", n)
	}
	if j := get(t, a, id); j.State != Done {
		t.Fatal(j.State)
	}
}

// 11. An old and a new release share the files: neither breaks.
func TestOldAndNewShareFiles(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	registerDefault(q)
	// What a later release may do: add a column and a kind of its own.
	for _, s := range []string{
		`ALTER TABLE jobs ADD COLUMN added_later TEXT NOT NULL DEFAULT 'x'`,
		`PRAGMA user_version = 99`,
		`INSERT INTO jobs(kind, state) VALUES('newer', 'queued')`,
	} {
		if _, err := q.db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	old := e.open()
	registerDefault(old)
	id := add(t, old, "task", e.task("a", 0))
	work(t, old)
	if j := get(t, old, id); j.State != Done {
		t.Fatal(j.State)
	}
	left, _ := old.Jobs(ctx, Filter{States: []State{Queued}})
	if len(left) != 1 || left[0].Kind != "newer" {
		t.Fatalf("a kind this release does not know was touched: %+v", left)
	}
	q.db.Exec(`INSERT INTO settings(name, value) VALUES('min_reader', '99')`)
	if _, err := Open(e.path, testOptions(e.dir)); !errors.Is(err, ErrNewerSchema) {
		t.Fatalf("want ErrNewerSchema, got %v", err)
	}
}

// 12. A damaged file or a full disk: the host program carries on.
func TestDamagedAndFull(t *testing.T) {
	e := newEnv(t)
	os.WriteFile(e.path, []byte(strings.Repeat("not a database ", 100)), 0o600)
	q, err := Open(e.path, testOptions(e.dir))
	if err == nil || q != nil {
		t.Fatal("a damaged file opened")
	}
	registerDefault(q) // a nil queue takes every call
	if _, _, err := q.Add(ctx, "task", task{}); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if err := errors.Join(q.Close(), nil); err != nil {
		t.Fatal(err)
	}
	if err := q.Work(ctx, WorkOptions{}); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}

	full := e.openAt(filepath.Join(e.dir, "full.db"))
	registerDefault(full)
	var pages int
	full.db.QueryRow(`PRAGMA page_count`).Scan(&pages)
	if _, err := full.db.Exec(fmt.Sprintf(`PRAGMA max_page_count = %d`, pages+2)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := full.Add(ctx, "task", task{Name: strings.Repeat("x", 1<<20)}); err == nil {
		t.Fatal("a write past the page limit succeeded")
	}
	full.db.Exec(`PRAGMA max_page_count = 100000`)
	id := add(t, full, "task", e.task("a", 0))
	work(t, full)
	if j := get(t, full, id); j.State != Done {
		t.Fatal(j.State)
	}
}

// 13. The worker outlives the hook that started it, and holds none of its pipes.
func TestWorkerOutlivesTheHook(t *testing.T) {
	e := newEnv(t)
	began := time.Now()
	out, err := helperCmd("hook", e.dir, e.path).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if len(lines(t, e.log, "end hook")) != 0 {
		t.Fatalf("the hook waited %s for its worker", time.Since(began))
	}
	eventually(t, "the detached worker to finish the job", func() bool { return len(lines(t, e.log, "end hook")) == 1 })
}
