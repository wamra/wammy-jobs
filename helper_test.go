package jobs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wamra/wammy-jobs/internal/filelock"
)

// The test binary is also the worker, the adder and the hook that the tests
// start as separate processes: <binary> helper <mode> <dir> <queue> [n].
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "helper" {
		if err := helper(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type task struct {
	Log   string // one line is appended per start and per end
	Name  string
	Sleep int    // milliseconds
	Hang  string // hang while this file exists
}

func (a task) do(ctx context.Context) error {
	record(a.Log, "start "+a.Name)
	for a.Hang != "" {
		if _, err := os.Stat(a.Hang); err != nil {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Duration(a.Sleep) * time.Millisecond):
	}
	record(a.Log, "end "+a.Name)
	return nil
}

func record(file, line string) {
	f, err := os.OpenFile(file, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	fmt.Fprintln(f, line)
}

func lines(t *testing.T, file, prefix string) []string {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		if l != "" && strings.HasPrefix(l, prefix) {
			out = append(out, l)
		}
	}
	return out
}

func testOptions(dir string) Options {
	return Options{
		MachineDir: filepath.Join(dir, "machine"),
		Poll:       10 * time.Millisecond,
		Linger:     500 * time.Millisecond,
		MinSlice:   20 * time.Millisecond,
	}
}

func registerDefault(q *Queue) {
	Handle(q, "task", func(ctx context.Context, r *Run[task]) error { return r.Args.do(ctx) }, Kind{})
	Handle(q, "model", func(ctx context.Context, r *Run[task]) error { return r.Args.do(ctx) }, Kind{Limit: "model"})
}

func helperCmd(mode, dir, queue string, more ...string) *exec.Cmd {
	exe, err := os.Executable()
	if err != nil {
		panic(err)
	}
	return exec.Command(exe, append([]string{"helper", mode, dir, queue}, more...)...)
}

func helper(args []string) error {
	mode, dir, path := args[0], args[1], args[2]
	if mode == "broken" { // a worker that dies before it opens the queue
		fmt.Fprint(os.Stderr, "loading\n\npanic: broken worker\n\ngoroutine 1 [running]:\nmain.main()\n\t/src/main.go:10 +0x1d\nexit status 2\n")
		os.Exit(2)
	}
	ctx := context.Background()
	o := testOptions(dir)
	if mode == "hook" {
		o.Spawn = helperCmd("work", dir, path).Args
	}
	if mode == "worker" { // a worker that can start workers, as a real program's does
		o.Spawn, mode = helperCmd("worker", dir, path).Args, "work"
	}
	if step := os.Getenv("CRASH_AT"); step != "" && mode == "work" {
		crashPoint = func(s string) {
			if s == step {
				fmt.Fprintln(os.Stderr, "starting\nworking on it\ncrash at", step)
				os.Exit(3)
			}
		}
	}
	q, err := Open(path, o)
	if err != nil {
		return err
	}
	defer q.Close()
	registerDefault(q)
	if n, _ := strconv.Atoi(os.Getenv("FAIL_FIRST")); mode == "work" && len(fileLines(filepath.Join(dir, "failed"))) < n {
		// A worker that cannot work: its kind is followed by one nobody registered.
		record(filepath.Join(dir, "failed"), "failed")
		Handle(q, "broken", func(context.Context, *Run[int]) error { return nil }, Kind{Then: "missing"})
	}
	switch mode {
	case "work":
		return q.Work(ctx, WorkOptions{})
	case "add":
		n, _ := strconv.Atoi(args[3])
		for range n {
			if _, _, err := q.Add(ctx, "task", task{Log: filepath.Join(dir, "log"), Name: "same"}, Key("same")); err != nil {
				return err
			}
		}
		return nil
	case "hook":
		_, _, err := q.Add(ctx, "task", task{Log: filepath.Join(dir, "log"), Name: "hook", Sleep: 1500})
		return err
	}
	return fmt.Errorf("unknown mode %q", mode)
}

type env struct {
	t         *testing.T
	dir, path string
	log       string
}

func newEnv(t *testing.T) *env {
	// Not t.TempDir: a detached worker may still hold files on Windows when the
	// test ends, and that must not fail the test.
	dir, err := os.MkdirTemp("", "jobs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return &env{t, dir, filepath.Join(dir, "jobs.db"), filepath.Join(dir, "log")}
}

func (e *env) open(change ...func(*Options)) *Queue {
	e.t.Helper()
	return e.openAt(e.path, change...)
}

func (e *env) openAt(path string, change ...func(*Options)) *Queue {
	e.t.Helper()
	o := testOptions(e.dir)
	for _, c := range change {
		c(&o)
	}
	q, err := Open(path, o)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { q.Close() })
	return q
}

func (e *env) task(name string, sleep int) task { return task{Log: e.log, Name: name, Sleep: sleep} }

func add(t *testing.T, q *Queue, kind string, args any, opts ...AddOption) int64 {
	t.Helper()
	id, _, err := q.Add(context.Background(), kind, args, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func work(t *testing.T, q *Queue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := q.Work(ctx, WorkOptions{}); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() != nil {
		t.Fatal("worker did not finish")
	}
}

func get(t *testing.T, q *Queue, id int64) Job {
	t.Helper()
	j, err := q.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func outcomes(t *testing.T, q *Queue, id int64) string {
	t.Helper()
	runs, err := q.Runs(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range runs {
		out = append(out, r.Outcome)
	}
	return strings.Join(out, ",")
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(60 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timed out waiting for " + what)
		}
	}
}

// start runs a helper process and kills it when the test ends.
func start(t *testing.T, cmd *exec.Cmd) *exec.Cmd {
	t.Helper()
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	return cmd
}

// holdLock holds file as a live process would, until the returned func is called.
func holdLock(t *testing.T, file string) func() {
	t.Helper()
	l, err := filelock.Try(file)
	if err != nil {
		t.Fatal(err)
	}
	return func() { l.Release() }
}

func fileLines(file string) []string {
	text, _ := os.ReadFile(file)
	return strings.Fields(string(text))
}
