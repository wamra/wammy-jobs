package jobs

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// outputs lists the worker output files of a queue with their contents.
func outputs(t *testing.T, q *Queue) map[string]string {
	t.Helper()
	out := map[string]string{}
	list, _ := os.ReadDir(q.path + workersSuffix)
	for _, f := range list {
		if strings.HasPrefix(f.Name(), "spawn-") {
			b, _ := os.ReadFile(filepath.Join(q.path+workersSuffix, f.Name()))
			out[f.Name()] = string(b)
		}
	}
	return out
}

func spawning(e *env) *Queue {
	q := e.open(func(o *Options) { o.Spawn = helperCmd("work", e.dir, e.path).Args })
	registerDefault(q)
	return q
}

// A link planted where worker output used to go is not written through.
func TestPlantedLogLinkIsNotFollowed(t *testing.T) {
	e := newEnv(t)
	q := spawning(e)
	victim := filepath.Join(e.dir, "victim.bin")
	want := bytes.Repeat([]byte("x"), 2<<20)
	os.WriteFile(victim, want, 0o600)
	if err := os.Symlink(victim, q.path+".worker.log"); err != nil {
		t.Skip("no symlinks here:", err)
	}
	os.MkdirAll(q.path+workersSuffix, 0o700)
	planted := filepath.Join(q.path+workersSuffix, "spawn-00000000000000aa.log")
	os.Symlink(victim, planted)
	old := time.Now().Add(-365 * 24 * time.Hour)
	os.Chtimes(victim, old, old) // as old as a file the sweep would remove
	t.Setenv(outputEnv, filepath.Base(planted))
	id := add(t, q, "task", e.task("a", 0))
	eventually(t, "the job to finish", func() bool { return get(t, q, id).State == Done })
	work(t, q) // a worker told that the planted link is its output
	if got, err := os.ReadFile(victim); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("the file behind the link changed: %d bytes, %v", len(got), err)
	}
}

// A worker that leaves in good order leaves no output behind.
func TestCleanWorkerLeavesNoOutput(t *testing.T) {
	e := newEnv(t)
	q := spawning(e)
	id := add(t, q, "task", e.task("a", 0))
	eventually(t, "the job to finish", func() bool { return get(t, q, id).State == Done })
	// Removed, or emptied where an open file cannot be removed.
	eventually(t, "the output to go", func() bool {
		for _, text := range outputs(t, q) {
			if text != "" {
				return false
			}
		}
		var n int
		return q.db.QueryRow(`SELECT count(*) FROM workers`).Scan(&n) == nil && n == 0
	})
	if _, err := os.Lstat(q.path + ".worker.log"); err == nil {
		t.Fatal("the shared log file is back")
	}
}

// A worker that dies leaves what it printed, and the run says where.
func TestCrashedWorkerLeavesItsOutput(t *testing.T) {
	e := newEnv(t)
	q := spawning(e)
	t.Setenv("CRASH_AT", "claimed")
	id := add(t, q, "task", e.task("a", 0))
	var name string
	eventually(t, "the crash output", func() bool {
		for n, text := range outputs(t, q) {
			if strings.Contains(text, "crash at claimed") {
				name = n
			}
		}
		return name != ""
	})
	runs, err := q.Runs(ctx, id)
	if err != nil || len(runs) != 1 || filepath.Base(runs[0].Log) != name {
		t.Fatalf("runs %+v %v, want the log %s", runs, err, name)
	}
}

// Old output is cleared away when the next worker is started.
func TestOldOutputIsSwept(t *testing.T) {
	e := newEnv(t)
	q := spawning(e)
	dir := q.path + workersSuffix
	os.MkdirAll(dir, 0o700)
	file := func(name, text string, age time.Duration) string {
		p := filepath.Join(dir, name)
		os.WriteFile(p, []byte(text), 0o600)
		at := time.Now().Add(-age)
		os.Chtimes(p, at, at)
		return p
	}
	oldCrash := file("spawn-00000000000000a1.log", "panic", 15*24*time.Hour)
	newCrash := file("spawn-00000000000000a2.log", "panic", time.Hour)
	oldEmpty := file("spawn-00000000000000a3.log", "", time.Hour)
	newEmpty := file("spawn-00000000000000a4.log", "", 0)
	other := file("notes.txt", "", 400*24*time.Hour)
	id := add(t, q, "task", e.task("a", 0))
	eventually(t, "the job to finish", func() bool { return get(t, q, id).State == Done })
	for _, p := range []string{oldCrash, oldEmpty} {
		if _, err := os.Lstat(p); err == nil {
			t.Errorf("%s was kept", filepath.Base(p))
		}
	}
	for _, p := range []string{newCrash, newEmpty, other} {
		if _, err := os.Lstat(p); err != nil {
			t.Errorf("%s was removed", filepath.Base(p))
		}
	}
}

// A quiet worker's output file is empty and old, and must outlive a sweep.
func TestSweepSparesARunningWorker(t *testing.T) {
	e := newEnv(t)
	q := spawning(e)
	hang := filepath.Join(e.dir, "hang")
	os.WriteFile(hang, nil, 0o600)
	add(t, q, "task", task{Log: e.log, Name: "a", Hang: hang})
	eventually(t, "the job to start", func() bool { return len(lines(t, e.log, "start")) == 1 })
	dir := q.path + workersSuffix
	var mine string
	for name := range outputs(t, q) {
		mine = filepath.Join(dir, name)
	}
	old := time.Now().Add(-400 * 24 * time.Hour)
	if err := os.Chtimes(mine, old, old); err != nil {
		t.Fatal(err)
	}
	q.sweepOutput(dir)
	_, err := os.Lstat(mine)
	os.Remove(hang)
	eventually(t, "the job to end", func() bool { return len(lines(t, e.log, "end")) == 1 })
	if err != nil {
		t.Fatal("the output file of a running worker was removed")
	}
}

// Workers that die on start cannot fill the folder.
func TestOutputFilesAreCapped(t *testing.T) {
	e := newEnv(t)
	q := spawning(e)
	dir := q.path + workersSuffix
	os.MkdirAll(dir, 0o700)
	for i := range 50 {
		p := filepath.Join(dir, fmt.Sprintf("spawn-%016x.log", i))
		os.WriteFile(p, []byte("panic"), 0o600)
		at := time.Now().Add(-time.Duration(i) * time.Minute)
		os.Chtimes(p, at, at)
	}
	q.sweepOutput(dir)
	left := outputs(t, q)
	if len(left) != keptOutputs {
		t.Fatalf("%d files kept", len(left))
	}
	if _, ok := left["spawn-0000000000000000.log"]; !ok {
		t.Fatal("the newest file was removed")
	}
}
