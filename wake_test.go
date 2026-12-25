package jobs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func failures(e *env) int { return len(fileLines(filepath.Join(e.dir, "failed"))) }

// respawning is a queue whose workers can start workers themselves.
func respawning(e *env) *Queue {
	q := e.open(func(o *Options) { o.Spawn = helperCmd("worker", e.dir, e.path).Args })
	registerDefault(q)
	return q
}

// A worker that ends with an error starts its own replacement, so the jobs
// still queued do not wait for the next Add.
func TestFailedWorkerStartsASuccessor(t *testing.T) {
	e := newEnv(t)
	q := respawning(e)
	t.Setenv("FAIL_FIRST", "2")
	var ids []int64
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		ids = append(ids, add(t, q, "task", e.task(name, 0)))
	}
	eventually(t, "the successor to finish the jobs", func() bool {
		for _, id := range ids {
			if get(t, q, id).State != Done {
				return false
			}
		}
		return true
	})
	if n := failures(e); n != 2 {
		t.Fatalf("%d workers failed, want 2", n)
	}
	stopped := 0
	for _, ev := range events(t, q) {
		if ev.Kind == EventStopped {
			stopped++
		}
	}
	if stopped != 2 {
		t.Fatalf("%d stopped events, want 2: %+v", stopped, events(t, q))
	}
}

// A queue whose workers all fail does not start workers forever, and an
// explicit Wake starts over.
func TestSuccessorsAreCapped(t *testing.T) {
	e := newEnv(t)
	spawnGrace = 50 * time.Millisecond
	t.Cleanup(func() { spawnGrace = 5 * time.Second })
	q := respawning(e)
	t.Setenv("FAIL_FIRST", "1000")
	id := add(t, q, "task", e.task("a", 0))
	eventually(t, "the first worker and its successors to fail", func() bool { return failures(e) == 1+maxSuccessors })
	time.Sleep(500 * time.Millisecond)
	if n := failures(e); n != 1+maxSuccessors {
		t.Fatalf("%d workers were started, want %d", n, 1+maxSuccessors)
	}
	if j := get(t, q, id); j.State != Queued {
		t.Fatalf("the job is %s", j.State)
	}
	// More adds start one worker each, and none of those is replaced.
	for i := range 3 {
		time.Sleep(2 * spawnGrace)
		add(t, q, "task", e.task("more", 0))
		eventually(t, "the added job's worker to fail", func() bool { return failures(e) == 2+maxSuccessors+i })
	}
	time.Sleep(500 * time.Millisecond)
	if n := failures(e); n != 4+maxSuccessors {
		t.Fatalf("%d workers were started after 3 more adds, want %d", n, 4+maxSuccessors)
	}
	t.Setenv("FAIL_FIRST", "")
	time.Sleep(2 * spawnGrace)
	if err := q.Wake(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the woken worker to run the job", func() bool { return get(t, q, id).State == Done })
	var chain int
	if q.db.QueryRow(`SELECT count(*) FROM settings WHERE name='successors'`).Scan(&chain); chain != 0 {
		t.Fatal("a done job did not start the count again")
	}
}

// A worker that listed itself and then cannot write its results is replaced
// too, and that also stops after maxSuccessors.
func TestWorkerThatCannotRecordIsReplacedAFewTimes(t *testing.T) {
	e := newEnv(t)
	q := respawning(e)
	if _, err := q.db.Exec(`DROP TABLE runs`); err != nil {
		t.Fatal(err)
	}
	add(t, q, "task", e.task("a", 0))
	stopped := func() (n int) {
		for _, ev := range events(t, q) {
			if ev.Kind == EventStopped {
				n++
			}
		}
		return n
	}
	eventually(t, "the worker and its replacements to stop", func() bool { return stopped() == 1+maxSuccessors })
	time.Sleep(500 * time.Millisecond)
	if n := stopped(); n != 1+maxSuccessors {
		t.Fatalf("%d workers stopped with an error, want %d", n, 1+maxSuccessors)
	}
}

// A worker that was told to stop does not start another.
func TestStoppedWorkerStartsNothing(t *testing.T) {
	e := newEnv(t)
	plain := e.open()
	registerDefault(plain)
	hang := filepath.Join(e.dir, "hang")
	os.WriteFile(hang, nil, 0o600)
	add(t, plain, "task", task{Log: e.log, Name: "first", Hang: hang})
	second := add(t, plain, "task", e.task("second", 0))

	q := respawning(e)
	stop, cancel := context.WithCancel(ctx)
	finished := make(chan error)
	go func() { finished <- q.Work(stop, WorkOptions{}) }()
	eventually(t, "the first job to start", func() bool { return len(lines(t, e.log, "start first")) == 1 })
	cancel()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if n := len(outputs(t, q)); n != 0 {
		t.Fatalf("%d workers were started after a stop", n)
	}
	if j := get(t, q, second); j.State != Queued {
		t.Fatalf("the second job is %s", j.State)
	}
	// The jobs wait for a Wake.
	os.Remove(hang)
	if err := q.Wake(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the woken worker to run both jobs", func() bool {
		jobs, _ := q.Jobs(ctx, Filter{})
		for _, j := range jobs {
			if j.State != Done {
				return false
			}
		}
		return len(jobs) == 2
	})
}

// A job left running by a worker that died is picked up by a Wake, and a Wake
// with nothing to do starts nothing.
func TestWakeAfterACrash(t *testing.T) {
	e := newEnv(t)
	q := respawning(e)
	if err := q.Wake(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if n := len(outputs(t, q)); n != 0 {
		t.Fatalf("a wake of an empty queue started %d workers", n)
	}

	plain := e.open()
	registerDefault(plain)
	id := add(t, plain, "task", e.task("a", 0))
	cmd := helperCmd("work", e.dir, e.path)
	cmd.Env = append(os.Environ(), "CRASH_AT=claimed")
	if err := cmd.Run(); err == nil || cmd.ProcessState.ExitCode() != 3 {
		t.Fatalf("the worker did not crash: %v", err)
	}
	if j := get(t, q, id); j.State != Running {
		t.Fatalf("the job is %s after the crash", j.State)
	}
	if err := q.Wake(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the woken worker to run the job", func() bool { return get(t, q, id).State == Done })

	var nilQ *Queue
	if err := nilQ.Wake(ctx); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("wake of no queue: %v", err)
	}
}
