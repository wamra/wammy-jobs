package jobs

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/wamra/wammy-jobs/internal/filelock"
)

// WorkOptions configures Work.
type WorkOptions struct {
	// Concurrency is how many jobs run at once. Default 1.
	Concurrency int
}

// crashPoint lets tests kill a worker between two steps.
var crashPoint = func(string) {}

type worker struct {
	q        *Queue
	id       string
	lockfile string
	claims   int
}

type candidate struct {
	id        int64
	kind, key string
	effective int
}

// Work runs queued jobs of the registered kinds until none is due soon, then
// returns. Cancelling ctx stops the running jobs and puts them back in the
// queue without counting the attempt.
func (q *Queue) Work(ctx context.Context, o WorkOptions) error {
	if q == nil {
		return ErrUnavailable
	}
	id, err := q.work(ctx, o)
	if err == nil {
		q.dropOutput()
	} else {
		// Said here, where it can be said: the caller may be a detached
		// process that nobody watches.
		recordEvent(q.db, ms(q.o.Now()), EventStopped, id, summarize(err.Error()), q.ownOutputName())
		// A worker that never got as far as listing itself must not make the
		// next start wait out the grace of this one.
		for _, k := range q.kindNames() {
			q.db.Exec(`DELETE FROM settings WHERE name=?`, "spawn:"+k)
		}
		if ctx.Err() == nil {
			// Not asked to stop: the jobs still queued must not wait for the
			// next Add. Bounded, so a queue that cannot work does not spin.
			q.wake(context.WithoutCancel(ctx), true)
		}
	}
	return err
}

func (q *Queue) work(ctx context.Context, o WorkOptions) (id string, err error) {
	err = q.workLoop(ctx, o, &id)
	return id, err
}

func (q *Queue) workLoop(ctx context.Context, o WorkOptions, id *string) error {
	kinds := q.kindNames()
	if len(kinds) == 0 {
		return fmt.Errorf("%w: none registered", ErrUnknownKind)
	}
	for _, k := range kinds {
		if reg, _ := q.registered(k); reg.Then != "" && !slices.Contains(kinds, reg.Then) {
			return fmt.Errorf("%w: %q follows %q", ErrUnknownKind, reg.Then, k)
		}
	}
	slots := max(o.Concurrency, 1)
	bg := context.WithoutCancel(ctx)

	var b [8]byte
	rand.Read(b[:])
	w := &worker{q: q, id: hex.EncodeToString(b[:])}
	*id = w.id
	dir, err := q.workersDir()
	if err != nil {
		return err
	}
	q.sweepOutput(dir)
	w.lockfile = q.lockPath(w.id)
	// Locked before it is listed: a listed worker without a lock is dead.
	lock, err := filelock.Try(w.lockfile)
	if err != nil {
		return err
	}
	defer func() {
		lock.Release()
		os.Remove(w.lockfile)
	}()
	raw, _ := json.Marshal(kinds)
	err = write(bg, q.db, func(tx *sql.Tx) error {
		if _, err := tx.Exec(`INSERT INTO workers(id, pid, lockfile, kinds, started) VALUES(?,?,?,?,?)`,
			w.id, os.Getpid(), w.lockfile, string(raw), ms(q.o.Now())); err != nil {
			return err
		}
		for _, k := range kinds {
			if _, err := tx.Exec(`DELETE FROM settings WHERE name=?`, "spawn:"+k); err != nil {
				return err
			}
		}
		// Which output file is this worker's, for whoever finds it dead.
		if out := q.ownOutput(); out != "" {
			_, err := tx.Exec(`INSERT OR REPLACE INTO settings(name, value) VALUES(?,?)`, "output:"+w.id, filepath.Base(out))
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	crashPoint("registered")
	var recovered time.Time
	left := false
	defer func() {
		q.m.stopWaiting(w.id, nil)
		if !left {
			q.db.Exec(`DELETE FROM workers WHERE id=?`, w.id)
		}
		q.db.Exec(`DELETE FROM settings WHERE name=?`, "output:"+w.id)
	}()
	if err := q.trim(bg); err != nil {
		return err
	}
	q.recordOrphans(bg)

	done := make(chan error)
	running := 0
	var failure error
	stopping := false
	for {
		if !stopping && (ctx.Err() != nil || failure != nil) {
			// From here on a new job must start a new worker, and this one
			// must not hold anyone's place in a line.
			stopping = true
			if _, err := q.db.ExecContext(bg, `UPDATE workers SET kinds='[]' WHERE id=?`, w.id); err != nil {
				failure = errors.Join(failure, err)
			}
			q.m.stopWaiting(w.id, nil)
		}
		if ctx.Err() == nil && failure == nil {
			if running == 0 || time.Since(recovered) >= time.Second {
				recovered = time.Now()
				if err := w.recover(bg); err != nil {
					failure = err
				}
			}
			for running < slots && failure == nil {
				c, ok, err := w.claim(bg)
				if err != nil {
					failure = err
				}
				if !ok {
					break
				}
				running++
				go func() { done <- w.execute(ctx, c) }()
			}
		}
		if running == 0 {
			if ctx.Err() != nil || failure != nil {
				return failure
			}
			crashPoint("leaving")
			gone, err := w.leave(bg, kinds)
			if err != nil {
				return err
			}
			if gone {
				left = true
				return nil
			}
		}
		stop := ctx.Done()
		if ctx.Err() != nil {
			stop = nil // already stopping: wait for the running jobs
		}
		select {
		case err := <-done:
			running--
			failure = errors.Join(failure, err)
		case <-time.After(q.o.Poll):
		case <-stop:
		}
	}
}

// leave removes the worker if nothing is due within Linger. It is one write
// transaction, so a job added meanwhile is either seen here or finds no worker.
func (w *worker) leave(ctx context.Context, kinds []string) (gone bool, err error) {
	err = write(ctx, w.q.db, func(tx *sql.Tx) error {
		query, args := pending(kinds)
		var next sql.NullInt64
		if err := tx.QueryRow(`SELECT min(max(run_at, not_before)) `+query, args...).Scan(&next); err != nil {
			return err
		}
		if next.Valid && fromMS(next.Int64).Sub(w.q.o.Now()) <= w.q.o.Linger {
			return nil
		}
		gone = true
		if _, err := tx.Exec(`DELETE FROM settings WHERE name=?`, "output:"+w.id); err != nil {
			return err
		}
		_, err := tx.Exec(`DELETE FROM workers WHERE id=?`, w.id)
		return err
	})
	return gone && err == nil, err
}

// pending selects the queued jobs a worker of these kinds could run now or later.
func pending(kinds []string) (string, []any) {
	args := make([]any, len(kinds))
	for i, k := range kinds {
		args[i] = k
	}
	return `FROM jobs j WHERE state='queued' AND kind IN (?` + strings.Repeat(",?", len(kinds)-1) + `)
		AND NOT EXISTS (SELECT 1 FROM settings s WHERE s.name = 'paused:' || j.kind)
		AND (key='' OR NOT EXISTS (SELECT 1 FROM jobs r WHERE r.state='running' AND r.kind=j.kind AND r.key=j.key))`, args
}

// candidates lists the jobs due now, most urgent first.
func (q *Queue) candidates(ctx context.Context, kinds []string) ([]candidate, error) {
	now := ms(q.o.Now())
	query, args := pending(kinds)
	step := max(q.o.AgingStep.Milliseconds(), 1)
	args = append([]any{now, step}, args...)
	args = append(args, now, now)
	rows, err := q.db.QueryContext(ctx, `SELECT id, kind, key, priority + max(0, ? - queued_since) / ? AS effective `+
		query+` AND run_at<=? AND not_before<=? ORDER BY effective DESC, queued_since, id LIMIT 50`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.kind, &c.key, &c.effective); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

type claimed struct {
	runState
	reg    registration
	holder string
}

func (w *worker) claim(ctx context.Context) (*claimed, bool, error) {
	q := w.q
	kinds := q.kindNames()
	blocked := map[string]bool{}
query:
	if len(kinds) == 0 {
		q.m.stopWaiting(w.id, blocked)
		return nil, false, nil
	}
	list, err := q.candidates(ctx, kinds)
	if err != nil {
		return nil, false, err
	}
	for _, c := range list {
		reg, ok := q.registered(c.kind)
		if !ok {
			continue
		}
		// Unique per claim, so a late release cannot free a newer run.
		w.claims++
		cl := &claimed{reg: reg, holder: fmt.Sprintf("%s/%d/%d", w.id, c.id, w.claims)}
		if reg.Limit != "" {
			got, err := q.m.acquire(ctx, reg.Limit, cl.holder, w.id, w.lockfile, c.effective)
			if err != nil {
				return nil, false, err
			}
			if !got {
				blocked[reg.Limit] = true
				// Ask again without this limit's kinds: they may be all of the list.
				kinds = slices.DeleteFunc(kinds, func(k string) bool {
					r, _ := q.registered(k)
					return r.Limit == reg.Limit
				})
				goto query
			}
		}
		crashPoint("limit")
		got := false
		// Many workers read the same list: look again before taking the write lock.
		var state State
		if err := q.db.QueryRowContext(ctx, `SELECT state FROM jobs WHERE id=?`, c.id).Scan(&state); err != nil || state != Queued {
			if reg.Limit != "" {
				q.m.release(reg.Limit, cl.holder)
			}
			continue
		}
		err = write(ctx, q.db, func(tx *sql.Tx) error {
			now := ms(q.o.Now())
			res, err := tx.Exec(`UPDATE jobs SET state='running', worker=?, run_no=run_no+1, attempts=attempts+1, cancel=0, progress_at=?
				WHERE id=? AND state='queued' AND run_at<=? AND not_before<=?
				AND (key='' OR NOT EXISTS (SELECT 1 FROM jobs r WHERE r.state='running' AND r.kind=jobs.kind AND r.key=jobs.key))`,
				w.id, now, c.id, now, now)
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil || n == 0 {
				return err
			}
			r, _, err := loadRow(tx, c.id)
			if err != nil {
				return err
			}
			got = true
			cl.runState = runState{q: q, id: r.id, key: r.key, number: r.runNo, attempt: r.attempts, effective: c.effective,
				limit: reg.Limit, args: []byte(r.args), started: q.o.Now()}
			_, err = tx.Exec(`INSERT INTO runs(job_id, number, trigger, started, outcome, log) VALUES(?,?,?,?,'running',?)`,
				r.id, r.runNo, r.trigger, now, q.ownOutput())
			return err
		})
		if err != nil || !got {
			if reg.Limit != "" {
				q.m.release(reg.Limit, cl.holder)
			}
			if err != nil {
				return nil, false, err
			}
			continue
		}
		q.m.stopWaiting(w.id, nil)
		crashPoint("claimed")
		return cl, true, nil
	}
	q.m.stopWaiting(w.id, blocked)
	return nil, false, nil
}

// lockPath is where the worker with this id keeps its lock. The lockfile
// column says the same for a well-formed row and is never read.
func (q *Queue) lockPath(id string) string {
	return filepath.Join(q.path+workersSuffix, id+".lock")
}

// workerAlive reports whether the worker of a workers row still runs.
func (q *Queue) workerAlive(id string) bool {
	return validWorkerID(id) && alive(q.lockPath(id))
}

type other struct{ id string }

func (w *worker) others(ctx context.Context) ([]other, error) {
	rows, err := w.q.db.QueryContext(ctx, `SELECT id FROM workers WHERE id<>?`, w.id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []other
	for rows.Next() {
		var o other
		if err := rows.Scan(&o.id); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// recover puts back the jobs of workers that died.
func (w *worker) recover(ctx context.Context) error {
	// Probe without the write lock: most of the time nobody has died.
	others, err := w.others(ctx)
	if err != nil {
		return err
	}
	var gone []other
	for _, o := range others {
		if !w.q.workerAlive(o.id) {
			gone = append(gone, o)
		}
	}
	var orphans int
	err = w.q.db.QueryRowContext(ctx, `SELECT count(*) FROM jobs WHERE state='running' AND worker<>? AND worker NOT IN (SELECT id FROM workers)`, w.id).Scan(&orphans)
	if err != nil || (len(gone) == 0 && orphans == 0) {
		return err
	}
	return write(ctx, w.q.db, func(tx *sql.Tx) error {
		// A dead worker's lock is never taken again, so it is still dead.
		why := map[string]string{}
		for _, d := range gone {
			res, err := tx.Exec(`DELETE FROM workers WHERE id=?`, d.id)
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil || n == 0 {
				continue // another worker found it first and has said so
			}
			var output string
			if err := tx.QueryRow(`SELECT value FROM settings WHERE name=?`, "output:"+d.id).Scan(&output); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if !validOutputName(output) {
				output = ""
			}
			why[d.id] = w.q.outputSummary(output)
			if err := recordEvent(tx, ms(w.q.o.Now()), EventCrashed, d.id, why[d.id], output); err != nil {
				return err
			}
			if _, err := tx.Exec(`DELETE FROM settings WHERE name=?`, "output:"+d.id); err != nil {
				return err
			}
			if validWorkerID(d.id) {
				os.Remove(w.q.lockPath(d.id))
			}
		}
		rows, err := tx.Query(`SELECT id, worker FROM jobs WHERE state='running' AND worker<>? AND worker NOT IN (SELECT id FROM workers)`, w.id)
		if err != nil {
			return err
		}
		var ids []int64
		died := map[int64]string{}
		for rows.Next() {
			var id int64
			var owner string
			if err := rows.Scan(&id, &owner); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
			died[id] = "the worker died while running it"
			if why[owner] != "" {
				died[id] += ": " + why[owner]
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		for _, id := range ids {
			r, _, err := loadRow(tx, id)
			if errors.Is(err, ErrNotFound) {
				continue
			} else if err != nil {
				return err
			}
			if _, err := tx.Exec(`UPDATE runs SET finished=?, outcome='crashed', error=? WHERE job_id=? AND number=? AND outcome='running'`,
				ms(w.q.o.Now()), died[id], r.id, r.runNo); err != nil {
				return err
			}
			switch {
			case r.cancel:
				err = w.q.finish(tx, r.id, Cancelled, "")
			case r.attempts >= r.maxAttempts:
				// A job that kills its worker every time must not run forever.
				err = w.q.finish(tx, r.id, Failed, died[id])
			default:
				err = w.q.requeue(tx, r, r.attempts, time.Time{}, died[id])
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// execute runs one claimed job and records how it ended.
func (w *worker) execute(ctx context.Context, c *claimed) error {
	q := w.q
	if c.limit != "" {
		defer q.m.release(c.limit, c.holder)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.reg.Timeout > 0 {
		var stop context.CancelFunc
		runCtx, stop = context.WithTimeout(runCtx, c.reg.Timeout)
		defer stop()
	}
	finished := make(chan struct{})
	watched := make(chan struct{})
	go func() { // watch for a cancel request or a newer run
		defer close(watched)
		for {
			select {
			case <-finished:
				return
			case <-time.After(q.o.Poll):
			}
			var asked bool
			var number int
			err := q.db.QueryRow(`SELECT cancel, run_no FROM jobs WHERE id=?`, c.id).Scan(&asked, &number)
			if errors.Is(err, sql.ErrNoRows) || (err == nil && (asked || number != c.number)) {
				cancel()
				return
			}
		}
	}()
	runErr := call(runCtx, c)
	close(finished)
	<-watched
	stopping := ctx.Err() != nil
	crashPoint("ran")
	return w.record(context.WithoutCancel(ctx), c, runErr, stopping)
}

func call(ctx context.Context, c *claimed) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v\n%s", p, debug.Stack())
		}
	}()
	return c.reg.fn(ctx, &c.runState)
}

// record writes the result of a run, unless the run no longer owns the job.
func (w *worker) record(ctx context.Context, c *claimed, runErr error, stopping bool) error {
	q := w.q
	then := ""
	err := write(ctx, q.db, func(tx *sql.Tx) error {
		outcome, text := "done", ""
		if runErr != nil {
			text = runErr.Error()
		}
		r, state, err := loadRow(tx, c.id)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		var wait *waitError
		var permanent *permanentError
		now := q.o.Now()
		switch {
		case err != nil || state != Running || r.runNo != c.number:
			outcome = "stale"
			err = nil
		case runErr == nil:
			err = q.finish(tx, r.id, Done, "")
			if err == nil && c.reg.Then != "" {
				next, ok := q.registered(c.reg.Then)
				if !ok {
					return fmt.Errorf("%w: %q follows %q", ErrUnknownKind, c.reg.Then, r.kind)
				}
				then = c.reg.Then
				_, _, err = q.insert(tx, then, r.args, addSpec{key: r.key, priority: &next.Priority, trigger: "after " + r.kind})
			}
		case r.cancel:
			outcome = "cancelled"
			err = q.finish(tx, r.id, Cancelled, "")
		case errors.Is(runErr, errGiveWay):
			outcome, text = "gave way", ""
			err = q.requeue(tx, r, r.attempts-1, time.Time{}, "")
		case stopping:
			outcome = "stopped"
			err = q.requeue(tx, r, r.attempts-1, time.Time{}, "")
		case errors.As(runErr, &wait):
			outcome = "waiting"
			err = q.requeue(tx, r, r.attempts-1, now.Add(wait.after), text)
		case errors.As(runErr, &permanent) || r.attempts >= c.reg.maxAttempts():
			outcome = "failed"
			err = q.finish(tx, r.id, Failed, text)
		default:
			outcome = "retry"
			err = q.requeue(tx, r, r.attempts, now.Add(c.reg.backoff(r.attempts)), text)
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(`UPDATE runs SET finished=?, outcome=?, error=? WHERE job_id=? AND number=? AND outcome='running'`,
			ms(now), outcome, text, c.id, c.number)
		crashPoint("recording")
		return err
	})
	if err != nil {
		return err
	}
	crashPoint("recorded")
	if then != "" {
		return q.ensureWorker(ctx, then)
	}
	return nil
}

// trim forgets finished jobs older than History.
func (q *Queue) trim(ctx context.Context) error {
	cutoff := ms(q.o.Now().Add(-q.o.History))
	return write(ctx, q.db, func(tx *sql.Tx) error {
		if _, err := tx.Exec(`DELETE FROM jobs WHERE state IN ('done','failed','cancelled') AND finished<?`, cutoff); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM worker_events WHERE at<?`, cutoff); err != nil {
			return err
		}
		_, err := tx.Exec(`DELETE FROM runs WHERE job_id NOT IN (SELECT id FROM jobs)`)
		return err
	})
}
