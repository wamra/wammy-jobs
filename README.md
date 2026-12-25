# wammy-jobs

A durable job queue on SQLite for Go programs on one machine. There is no service to install: the program that adds a job makes sure a worker is running, the worker drains the queue and exits.

```sh
go get github.com/wamra/wammy-jobs@v0.3.0
```

Requires Go 1.26. The package name is `jobs`. SQLite comes from [ncruces/go-sqlite3](https://github.com/ncruces/go-sqlite3), so no C compiler is needed.

## When to use it

Use it when a command-line tool, hook or local app has background work that must survive the process that asked for it: indexing after an edit, calls to a local model server, syncing, imports. Several programs on the same machine can share limits such as "one job at a time against the model server".

Do not use it when:

- **Work has to spread over several machines.** This is for one machine only, with the database files on a local disk. Do not put them on a network share.
- **You need exactly-once.** A job runs at least once. A worker that dies leaves its job to be run again, so **every handler must be safe to run twice**.
- **You need a workflow engine.** There are simple chains (`Then`), but no branching, fan-in or compensation.

```mermaid
%%{init: {"theme": "dark", "themeVariables": {"background": "#0a0e17", "primaryColor": "#1f2937", "primaryTextColor": "#e2e8f0", "primaryBorderColor": "#334155", "lineColor": "#94a3b8"}}}%%
flowchart LR
    A["📥 your program: Add"] --> Q[("💾 jobs.db")]
    A -->|"starts if none running"| W["⚙️ worker: your program 'work'"]
    W <-->|"claim and record"| Q
    W <-->|"shared limits"| M[("🚦 machine.db")]
    D["📊 dashboard"] --> Q
    D -->|"list queues"| M
```

## Quick start

A complete program. `thumbs add FILE` queues a job and returns at once; `thumbs work` is the worker that `Options.Spawn` starts.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	jobs "github.com/wamra/wammy-jobs"
)

type thumb struct{ File string }

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: thumbs add FILE | thumbs work")
	}
	ctx := context.Background()

	// Use absolute paths: the worker inherits the adder's working directory.
	exe, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	config, err := os.UserConfigDir()
	if err != nil {
		log.Fatal(err)
	}
	q, err := jobs.Open(filepath.Join(config, "thumbs", "jobs.db"), jobs.Options{
		Owner: "thumbs",
		Spawn: []string{exe, "work"},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer q.Close()

	// Register every kind before adding or working.
	jobs.Handle(q, "thumb", func(ctx context.Context, r *jobs.Run[thumb]) error {
		fmt.Println("making a thumbnail of", r.Args.File) // kept only if the worker dies
		return nil
	}, jobs.Kind{})

	switch os.Args[1] {
	case "add":
		if len(os.Args) != 3 {
			log.Fatal("usage: thumbs add FILE")
		}
		id, merged, err := q.Add(ctx, "thumb", thumb{os.Args[2]}, jobs.Key(os.Args[2]))
		if err != nil {
			log.Fatal(err) // with id != 0 the job is queued, but no worker started
		}
		fmt.Println("job", id, "merged:", merged)
	case "work":
		if err := q.Work(ctx, jobs.WorkOptions{Concurrency: 2}); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatal("usage: thumbs add FILE | thumbs work")
	}
}
```

Leave `Spawn` empty if your program calls `Work` itself (see [example_test.go](example_test.go)).

`Work` runs the registered kinds until nothing is due within `Linger` (default 2m, which covers the default delays of 5 attempts), then returns. Cancelling its context stops the running jobs and puts them back without counting the attempt.

## Features

The snippets below assume `q`, `ctx` and registered handlers as above.

### Merge and settle

```go
// At most one queued job per kind and key. A newer add replaces its arguments.
q.Add(ctx, "index", args, jobs.Key(repo))

// A burst of edits becomes one run: wait until no add for 2s, but never longer
// than 30s. Without MaxWait the bound is ten times the settle delay.
q.Add(ctx, "index", args, jobs.Key(repo),
	jobs.Settle(2*time.Second), jobs.MaxWait(30*time.Second))
```

- A job that is already running does not absorb new adds. One more job is queued and waits for the running one to finish.
- A merge keeps the higher priority. An add without `Settle` can only bring the run time forward.
- If a failed or interrupted job is requeued while a duplicate is queued, the two become one: the older id and attempt count stay, with the newer arguments. The duplicate's id no longer exists.

Also available: `jobs.Delay(d)` and `jobs.Trigger("what asked for this")`.

### Priority and aging

```go
jobs.Handle(q, "embed", embed, jobs.Kind{Priority: 10}) // higher runs first
q.Add(ctx, "embed", args, jobs.Priority(20))            // override for one job
```

A waiting job gains one priority point for each `Options.AgingStep` (default 30s), so it is not held back forever by a steady stream of more urgent work.

### Shared limits

```go
jobs.Handle(q, "summarize", summarize, jobs.Kind{Limit: "model"})

// One at a time, at most one start every 500ms.
q.SetLimit(ctx, "model", jobs.Limit{Concurrent: 1, Every: 500 * time.Millisecond})
```

Every program that uses the same name and the same machine directory takes turns, more urgent waiters first. The default machine directory is per user. A limit that was never set allows one job at a time. A holder whose process died is removed.

### Give way

A long job can step aside for more urgent work on the same limit, and resume later.

```go
func summarize(ctx context.Context, r *jobs.Run[doc]) error {
	var next int
	if _, err := r.Load(ctx, &next); err != nil {
		return err
	}
	for ; next < len(r.Args.Parts); next++ {
		if r.ShouldGiveWay() {
			if err := r.Save(ctx, next); err != nil {
				return err
			}
			return r.GiveWay() // requeued, attempt not counted
		}
		// ... process r.Args.Parts[next]
	}
	return nil
}
```

`ShouldGiveWay` is always false for a kind without a `Limit`, and during the first `Options.MinSlice` (default 2s) of a run.

### Retries, Wait and Permanent

An error or a panic is retried. By default a job is tried 5 times, with delays of 1s, 4s, 16s and so on, up to 1h.

```go
jobs.Handle(q, "fetch", func(ctx context.Context, r *jobs.Run[req]) error {
	err := fetch(ctx, r.Args)
	switch {
	case errors.Is(err, errServerDown):
		return jobs.Wait(err, time.Minute) // not the job's fault: attempt not counted
	case errors.Is(err, errBadRequest):
		return jobs.Permanent(err) // no retry can fix it: fail now
	}
	return err
}, jobs.Kind{MaxAttempts: 3, Timeout: 30 * time.Second})
```

`Timeout` and cancellation work through the context, so the handler has to honour it. `Kind.Backoff` replaces the delay schedule. Nothing limits how many times a job may `Wait`.

### Progress, cancel and checkpoint

```go
r.Progress(done, total)  // shown as Job.ProgressDone and ProgressTotal
err := r.Save(ctx, state) // jobs.ErrLost: another run owns the job, stop
ok, err := r.Load(ctx, &state)

err = q.Cancel(ctx, id) // queued: cancelled at once. Running: its context is cancelled
```

A running job with no progress for `Options.StallAfter` (default 10m) is listed with `Stalled` set. It is only a flag. A saved checkpoint is dropped when a merge changes the job's arguments.

### Chains

```go
jobs.Handle(q, "parse", parse, jobs.Kind{Then: "embed"})
jobs.Handle(q, "embed", embed, jobs.Kind{})
```

When a `parse` job is done, an `embed` job with the same key and arguments is queued in the same transaction. `Work` refuses to start if the `Then` kind is not registered.

### History

```go
runs, err := q.Runs(ctx, id) // one RunRecord per attempt, oldest first
```

`Outcome` is one of `running`, `done`, `retry`, `failed`, `cancelled`, `waiting`, `gave way`, `stopped`, `crashed` or `stale`. Finished jobs and their runs are removed after `Options.History` (default 14 days), when a worker starts.

### Worker events

A worker that dies, never starts, or stops with an error is recorded in the queue database, one short line each.

```go
events, err := q.Events(ctx, 0) // newest first, 200 by default
for _, e := range events {
	fmt.Println(e.At, e.Kind, e.Summary) // 2026-01-05 10:00 crashed panic: nil map
}
```

| `Kind` | When | Recorded by |
|---|---|---|
| `jobs.EventCrashed` | a worker died | the next worker on the queue |
| `jobs.EventFailedToStart` | a started worker printed something and never reached the queue | the next start or the next worker, 10 s or more later |
| `jobs.EventStopped` | `Work` returned an error | that worker |
| `jobs.EventSharedFileRebuilt` | the machine's shared file was damaged and was set aside | the program that found it |

`Summary` is one line: the Go panic or fatal error line if the worker printed one, else its last line, or the error. The full text stays in the file named by `Output`. A job that was running when its worker died gets the same line in its `RunRecord.Error`. Events are removed after `Options.History`.

### Wake and restart

A worker starts when a job is added, retried or resumed. Two more things keep jobs from waiting:

- A worker whose `Work` returns an error starts one replacement if jobs are still due. At most 3 replacements follow one another, and the count starts again when a job is done. Until then an `Add`, `Retry`, `Resume` or `Wake` starts one worker and nothing follows it. The worker's own `Options.Spawn` must be set for this, and it applies to any caller of `Work`, also one that runs it inline.
- `q.Wake(ctx)` starts a worker if a job is due within `Linger`, or was left running by a worker that died, and no live worker knows its kind. Call it from any hook or timer; it does nothing when there is nothing to do.

```go
q.Wake(ctx) // for example at session start: picks up what a crash or a stop left behind
```

A worker that was told to stop (its context was cancelled) starts nothing: its jobs wait for the next `Add` or `Wake`.

### Dashboards

```go
queues, err := jobs.Queues(ctx, "") // every queue opened on this machine that still exists
q, err := jobs.Open(queues[0].Path, jobs.Options{Owner: queues[0].Owner})

list, err := q.Jobs(ctx, jobs.Filter{States: []jobs.State{jobs.Failed}}) // newest first, 200 by default
job, err := q.Get(ctx, id)

err = q.Retry(ctx, id)        // failed or cancelled jobs, fresh attempt count
err = q.Pause(ctx, "embed")   // nothing new starts, running jobs finish
err = q.Resume(ctx, "embed")
```

No handlers are needed to list, cancel, retry or pause. Opening with an empty `Owner` keeps the recorded one. A dashboard without `Spawn` starts no worker, so a retried job waits for the owning program's next one.

If `Open` fails it returns a nil `*Queue`. Every method of a nil queue that returns an error returns `jobs.ErrUnavailable`, and `Handle` and `Close` do nothing, so a program can carry on without its queue.

## Files

| Path | What it is |
|---|---|
| the path given to `Open` | the queue database, with SQLite's `-wal` and `-shm` files beside it |
| `<queue>.workers/` | one lock file per running worker, used to detect dead ones |
| `<queue>.workers/spawn-*.log` | stdout and stderr of one spawned worker. Removed when the worker leaves in good order, so a file with text in it is from a worker that died. Nothing is removed while a worker runs; after that, files older than `Options.History` and all but the newest 20 go. |
| `<machine dir>/machine.db` | shared limits and the list of queues. Opened when a limit is first used; a queue that uses none works without it. |
| `<machine dir>/machine.db.damaged-<time>` | a shared file that was found damaged and set aside. A new one was made. The newest 3 are kept. |

The machine directory is `Options.MachineDir`, else `$WAMMY_JOBS_HOME`, else `wammy-jobs` under the user config directory (`os.UserConfigDir`).

The shared file holds nothing that is not rebuilt as programs run. After a rebuild, a limit's settings are the defaults (one at a time) until a program calls `SetLimit` again, and jobs that held a limit before the rebuild are not counted, so a limit can be exceeded until they finish. A program that had the old file open moves to the new one at its next use of a limit. A rebuild found by `Queues` alone records no event. On Windows a file that another program holds open cannot be set aside: jobs that need a limit fail with the error until those programs have closed it.

A spawned worker inherits the environment and working directory of the process that started it, and keeps them while it drains jobs added by others.

## Security

- **Job arguments are stored as plain JSON text. Never put secrets in them.** The same goes for checkpoints, error messages (a panic is stored with its stack) and anything a handler prints. Pass a reference and look the secret up in the handler.
- On macOS and Linux the files the library creates are owner-only (`0600`, directories `0700`). Files and directories that already exist keep their mode.
- **On Windows those modes do not restrict access:** Go uses only the owner-write bit there. The files get the permissions of the folder they are in, so keep them in a folder only your user can read, such as the default user config directory.
- Anyone who can write to a queue database can add or change jobs that your worker will run.

To report a vulnerability, see [SECURITY.md](SECURITY.md).

## Guarantees

Each row is covered by a test in [guarantees_test.go](guarantees_test.go) or [machine_test.go](machine_test.go).

| Situation | Behaviour |
|---|---|
| Fifty processes add the same key at once | one job is queued |
| Twenty workers on one queue | no job is claimed twice |
| A worker is killed at any step | the job is found again; if its result was not recorded, it runs again |
| A job kills its worker every time | it is failed after `MaxAttempts` |
| A job is added as the last worker leaves | it still runs (with `Spawn` set) |
| An old run reports after the job was taken over | the result is refused, `Save` returns `ErrLost` |
| A stop request or `Wait` | no attempt is used |
| A retry and a queued duplicate | they become one job |
| The holder of a limit is killed | the next in line gets it |
| A long job gives way while urgent work keeps arriving | it still finishes, if that work does not pile up without bound |
| The clock jumps mid-job | the running job does not run twice |
| An older release opens a newer database | it keeps working and leaves unknown kinds alone, unless the database says it cannot (`ErrNewerSchema`) |
| A damaged file or a full disk | you get an error, not a crash |
| The shared file is damaged, or another program holds it | queues open and jobs without a limit run; a damaged file is set aside and rebuilt |
| The process that added a job exits | the spawned worker carries on, holding none of its pipes |

## Limitations

- A retry (or `Wait`, or `Delay`) due later than `Linger` waits for the next trigger: the worker has left, and nothing wakes one until a job of that kind is added, retried or resumed, or you call `Wake` or `Work`.
- A crashed job is picked up by the next worker that runs on that queue, and that worker records the crash. A crashed worker cannot restart itself: call `Wake` from a hook to pick its job up. Nothing records a crash until the next worker runs.
- Under a backlog that grows without bound, a low-priority job can be delayed for a long time.
- A handler that ignores its context cannot be cancelled or timed out.
- If a spawned worker dies before it registers, adds in the next 5 seconds do not start another. Check the `spawn-*.log` files in `<queue>.workers/`.

## License

[MIT](LICENSE). Third-party notices: [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md). Contributing: [CONTRIBUTING.md](CONTRIBUTING.md).
