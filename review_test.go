package jobs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNilErrorsStayNil(t *testing.T) {
	if Wait(nil, time.Second) != nil || Permanent(nil) != nil {
		t.Fatal("a nil error became an error")
	}
}

// A worker that is stopping must not keep a new job from getting a worker.
func TestStoppingWorkerDoesNotCount(t *testing.T) {
	q := newEnv(t).open()
	release, running := make(chan struct{}), make(chan struct{})
	Handle(q, "slow", func(context.Context, *Run[int]) error {
		close(running)
		<-release
		return nil
	}, Kind{})
	add(t, q, "slow", 0)
	stop, cancel := context.WithCancel(ctx)
	finished := make(chan error)
	go func() { finished <- q.Work(stop, WorkOptions{}) }()
	<-running
	cancel()
	eventually(t, "the worker to step down", func() bool {
		var kinds string
		return q.db.QueryRow(`SELECT kinds FROM workers`).Scan(&kinds) == nil && kinds == "[]"
	})
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}

// Many urgent jobs on a full limit must not hide a job that needs none.
func TestBlockedLimitDoesNotHideOtherJobs(t *testing.T) {
	q := newEnv(t).open()
	lockfile := q.lockPath("00000000000000aa")
	os.MkdirAll(filepath.Dir(lockfile), 0o700)
	held, err := q.m.acquire(ctx, "full", "someone", "someone", lockfile, 1000)
	if err != nil || !held {
		t.Fatal(held, err)
	}
	// A holder is alive while its lock is held.
	lock := holdLock(t, lockfile)
	defer lock()
	ran := make(chan struct{})
	Handle(q, "blocked", func(context.Context, *Run[int]) error { return errors.New("ran past a full limit") }, Kind{Limit: "full", Priority: 50})
	Handle(q, "free", func(context.Context, *Run[int]) error { close(ran); return nil }, Kind{})
	for i := range 60 {
		add(t, q, "blocked", i)
	}
	add(t, q, "free", 0)
	stop, cancel := context.WithCancel(ctx)
	finished := make(chan error)
	go func() { finished <- q.Work(stop, WorkOptions{}) }()
	select {
	case <-ran:
	case <-time.After(30 * time.Second):
		t.Error("the free job never ran")
	}
	cancel()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}

// A worker that does not know a kind still honours how often it may be tried.
func TestRecoveryKeepsTheKindsMaxAttempts(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	Handle(q, "once", func(context.Context, *Run[int]) error { return nil }, Kind{MaxAttempts: 1})
	id := add(t, q, "once", 0)
	// As left behind by a worker that died while running it.
	if _, err := q.db.Exec(`UPDATE jobs SET state='running', attempts=1, run_no=1, worker='dead'`); err != nil {
		t.Fatal(err)
	}
	other := e.open()
	Handle(other, "another", func(context.Context, *Run[int]) error { return nil }, Kind{})
	work(t, other)
	if j := get(t, other, id); j.State != Failed {
		t.Fatal(j.State)
	}
}
