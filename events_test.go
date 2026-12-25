package jobs

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func events(t *testing.T, q *Queue) []Event {
	t.Helper()
	list, err := q.Events(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	return list
}

// A worker that dies while running a job: the next worker records why.
func TestCrashIsRecorded(t *testing.T) {
	e := newEnv(t)
	q := spawning(e)
	t.Setenv("CRASH_AT", "claimed")
	id := add(t, q, "task", e.task("a", 0))
	eventually(t, "the crash output", func() bool {
		for _, text := range outputs(t, q) {
			if strings.Contains(text, "crash at claimed") {
				return true
			}
		}
		return false
	})
	if n := len(events(t, q)); n != 0 {
		t.Fatalf("%d events before anyone looked", n)
	}
	t.Setenv("CRASH_AT", "")
	work(t, q)
	work(t, q) // a second look records nothing new
	list := events(t, q)
	if len(list) != 1 || list[0].Kind != EventCrashed || list[0].Summary != "crash at claimed" ||
		!validWorkerID(list[0].Worker) || !validOutputName(list[0].Output) || list[0].At.IsZero() {
		t.Fatalf("events %+v", list)
	}
	runs, _ := q.Runs(ctx, id)
	if len(runs) != 2 || runs[0].Outcome != "crashed" || get(t, q, id).State != Done {
		t.Fatalf("runs %+v", runs)
	}
	var lastError string
	q.db.QueryRow(`SELECT error FROM runs WHERE job_id=? AND number=1`, id).Scan(&lastError)
	if !strings.Contains(lastError, "crash at claimed") {
		t.Fatalf("the crashed run says %q", lastError)
	}
	// The full text stays in the file; the database holds one line.
	if text := outputs(t, q)[list[0].Output]; !strings.Contains(text, "crash at claimed") {
		t.Fatalf("output file: %q", text)
	}
}

// A worker that never gets as far as the queue.
func TestFailedStartIsRecorded(t *testing.T) {
	e := newEnv(t)
	orphanAge = 50 * time.Millisecond
	t.Cleanup(func() { orphanAge = 10 * time.Second })
	q := e.open(func(o *Options) { o.Spawn = helperCmd("broken", e.dir, e.path).Args })
	registerDefault(q)
	id := add(t, q, "task", e.task("a", 0))
	eventually(t, "the output of the broken worker", func() bool {
		for _, text := range outputs(t, q) {
			if strings.Contains(text, "goroutine") {
				return true
			}
		}
		return false
	})
	time.Sleep(2 * orphanAge)
	work(t, q)
	work(t, q)
	list := events(t, q)
	if len(list) != 1 || list[0].Kind != EventFailedToStart || list[0].Summary != "panic: broken worker" || list[0].Worker != "" {
		t.Fatalf("events %+v", list)
	}
	if get(t, q, id).State != Done {
		t.Fatal("the job did not run")
	}
}

// A worker that stops with an error says so itself.
func TestWorkerErrorIsRecorded(t *testing.T) {
	q := newEnv(t).open()
	registerDefault(q)
	if _, err := q.db.Exec(`DROP TABLE runs`); err != nil {
		t.Fatal(err)
	}
	add(t, q, "task", task{})
	err := q.Work(ctx, WorkOptions{})
	if err == nil {
		t.Fatal("worked without a runs table")
	}
	list := events(t, q)
	if len(list) != 1 || list[0].Kind != EventStopped || list[0].Output != "" || !strings.Contains(list[0].Summary, "runs") || !validWorkerID(list[0].Worker) {
		t.Fatalf("events %+v after %v", list, err)
	}
}

func TestEventsAreTrimmedWithHistory(t *testing.T) {
	e := newEnv(t)
	now := time.Now()
	q := e.open(func(o *Options) { o.Now = func() time.Time { return now } })
	registerDefault(q)
	if err := recordEvent(q.db, ms(now), EventCrashed, "", "old", ""); err != nil {
		t.Fatal(err)
	}
	now = now.Add(15 * 24 * time.Hour)
	work(t, q)
	if n := len(events(t, q)); n != 0 {
		t.Fatalf("%d old events kept", n)
	}
}

// A database made by the first release gains the new table and keeps its jobs.
func TestUpgradeFromFirstSchema(t *testing.T) {
	e := newEnv(t)
	db, err := openDB(e.path, queueMigrations[:1])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO jobs(kind, state, args) VALUES('task', 'queued', ?)`, `{"Log":"`+filepath.ToSlash(e.log)+`","Name":"old"}`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Query(`SELECT 1 FROM worker_events`); err == nil {
		t.Fatal("the first schema already has the events table")
	}
	db.Close()
	q := e.open()
	registerDefault(q)
	work(t, q)
	var version int
	q.db.QueryRow(`PRAGMA user_version`).Scan(&version)
	if version != len(queueMigrations) || len(lines(t, e.log, "end old")) != 1 || len(events(t, q)) != 0 {
		t.Fatalf("version %d", version)
	}
	// Opening again changes nothing.
	again, err := openDB(e.path, queueMigrations)
	if err != nil {
		t.Fatal(err)
	}
	again.Close()
	var nilQ *Queue
	if _, err := nilQ.Events(ctx, 0); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	_ = sql.ErrNoRows
	_ = os.ErrNotExist
}

// Twenty workers find the same dead worker: it is recorded once.
func TestCrashIsRecordedOnce(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	registerDefault(q)
	id := add(t, q, "task", e.task("a", 0))
	cmd := helperCmd("work", e.dir, e.path)
	cmd.Env = append(os.Environ(), "CRASH_AT=claimed")
	cmd.Run()
	for i := range 40 {
		add(t, q, "task", e.task(string(rune('b'+i)), 20))
	}
	done := make(chan error)
	for range 20 {
		go func() { done <- helperCmd("work", e.dir, e.path).Run() }()
	}
	for range 20 {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if list := events(t, q); len(list) != 1 || list[0].Kind != EventCrashed {
		t.Fatalf("events %+v", list)
	}
	if get(t, q, id).State != Done {
		t.Fatal("the crashed job did not run again")
	}
}

// A worker command that cannot be started at all.
func TestSpawnFailureIsRecorded(t *testing.T) {
	e := newEnv(t)
	q := e.open(func(o *Options) { o.Spawn = []string{filepath.Join(e.dir, "no-such-program")} })
	registerDefault(q)
	if _, _, err := q.Add(ctx, "task", task{}); err == nil {
		t.Fatal("no error from a worker that cannot start")
	}
	list := events(t, q)
	if len(list) != 1 || list[0].Kind != EventFailedToStart || !strings.Contains(list[0].Summary, "no-such-program") {
		t.Fatalf("events %+v", list)
	}
}

func TestSummarize(t *testing.T) {
	for text, want := range map[string]string{
		"":                           "",
		"one\n\n":                    "one",
		"start\nmiddle\nlast line\n": "last line",
		"hello\npanic: nil map\n\ngoroutine 1 [running]:\nmain.main()\n":          "panic: nil map",
		"panic: first [recovered]\n\tpanic: second\n":                             "panic: second",
		"x\nfatal error: all goroutines are asleep - deadlock!\n\ngoroutine 1:\n": "fatal error: all goroutines are asleep - deadlock!",
		strings.Repeat("é", 300):                                                  strings.Repeat("é", 200),
	} {
		if got := summarize(text); got != want {
			t.Errorf("summarize(%q) = %q, want %q", text, got, want)
		}
	}
}
