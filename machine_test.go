package jobs

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func machineFile(e *env) string { return filepath.Join(testOptions(e.dir).MachineDir, "machine.db") }

func damage(t *testing.T, e *env) {
	t.Helper()
	os.MkdirAll(filepath.Dir(machineFile(e)), 0o700)
	for _, side := range []string{"-wal", "-shm"} {
		os.Remove(machineFile(e) + side)
	}
	if err := os.WriteFile(machineFile(e), []byte(strings.Repeat("this is not a database\n", 400)), 0o600); err != nil {
		t.Fatal(err)
	}
}

// asides lists the damaged files that were set aside.
func asides(t *testing.T, e *env) []string {
	t.Helper()
	list, _ := filepath.Glob(machineFile(e) + ".damaged-*")
	var out []string
	for _, p := range list {
		if !strings.HasSuffix(p, "-wal") && !strings.HasSuffix(p, "-shm") {
			out = append(out, p)
		}
	}
	return out
}

func rebuilds(t *testing.T, q *Queue) (n int) {
	t.Helper()
	for _, ev := range events(t, q) {
		if ev.Kind == EventSharedFileRebuilt {
			n++
		}
	}
	return n
}

// A damaged shared file does not stop a queue from opening and working. It is
// set aside, a new one is made, and that is recorded.
func TestDamagedSharedFileIsSetAside(t *testing.T) {
	e := newEnv(t)
	damage(t, e)
	q, err := Open(e.path, testOptions(e.dir))
	if err != nil {
		t.Fatalf("open with a damaged shared file: %v", err)
	}
	t.Cleanup(func() { q.Close() })
	registerDefault(q)
	id := add(t, q, "task", e.task("a", 0))
	work(t, q)
	if j := get(t, q, id); j.State != Done {
		t.Fatalf("the job is %s", j.State)
	}
	list := asides(t, e)
	if len(list) != 1 {
		t.Fatalf("%d files set aside, want 1", len(list))
	}
	if text, _ := os.ReadFile(list[0]); !strings.HasPrefix(string(text), "this is not a database") {
		t.Fatal("the file set aside is not the damaged one")
	}
	if n := rebuilds(t, q); n != 1 {
		t.Fatalf("%d rebuild events, want 1: %+v", n, events(t, q))
	}
	queues, err := Queues(ctx, testOptions(e.dir).MachineDir)
	if err != nil || len(queues) != 1 || queues[0].Path != e.path {
		t.Fatalf("the new shared file lists %v, %v", queues, err)
	}
}

// The shared file is damaged after the queue was opened: a job that needs a
// limit still runs.
func TestDamagedSharedFileIsRebuiltForALimit(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	registerDefault(q)
	damage(t, e)
	id := add(t, q, "model", e.task("a", 0))
	work(t, q)
	if j := get(t, q, id); j.State != Done {
		t.Fatalf("the job is %s (%s)", j.State, j.Error)
	}
	if len(asides(t, e)) != 1 || rebuilds(t, q) != 1 {
		t.Fatalf("%d set aside, %d events", len(asides(t, e)), rebuilds(t, q))
	}
	// The limit works on the new file.
	second := add(t, q, "model", e.task("b", 0))
	work(t, q)
	if j := get(t, q, second); j.State != Done {
		t.Fatalf("the second job is %s", j.State)
	}
	if len(asides(t, e)) != 1 {
		t.Fatal("a healthy file was set aside")
	}
}

// Many programs find the damaged file at once: it is set aside once.
func TestDamagedSharedFileIsSetAsideOnce(t *testing.T) {
	e := newEnv(t)
	damage(t, e)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			q, err := Open(filepath.Join(e.dir, "q"+string(rune('a'+i))+".db"), testOptions(e.dir))
			if err != nil {
				errs <- err
				return
			}
			defer q.Close()
			registerDefault(q)
			if _, _, err := q.Add(ctx, "model", e.task("a", 0)); err != nil {
				errs <- err
				return
			}
			errs <- q.Work(ctx, WorkOptions{})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if n := len(lines(t, e.log, "end a")); n != 8 {
		t.Fatalf("%d of 8 jobs ran", n)
	}
	if n := len(asides(t, e)); n != 1 {
		t.Fatalf("%d files set aside, want 1", n)
	}
}

// Another program holds the shared file: opening a queue and running a job
// that needs no limit do not wait for it.
func TestBusySharedFileDoesNotHoldUpOpen(t *testing.T) {
	e := newEnv(t)
	first := e.open() // creates the shared file
	first.Close()
	holder, err := openDB(machineFile(e), machineMigrations)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	release := make(chan struct{})
	held := make(chan struct{})
	finished := make(chan error)
	go func() {
		finished <- write(ctx, holder, func(*sql.Tx) error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	started := time.Now()
	q, err := Open(e.path, testOptions(e.dir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	registerDefault(q)
	id := add(t, q, "task", e.task("a", 0))
	work(t, q)
	took := time.Since(started)
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if j := get(t, q, id); j.State != Done {
		t.Fatalf("the job is %s", j.State)
	}
	if took > 5*time.Second {
		t.Fatalf("open, add and work took %s behind a busy shared file", took)
	}
	if len(asides(t, e)) != 0 {
		t.Fatal("a busy file was taken for a damaged one")
	}
}
