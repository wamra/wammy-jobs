package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

// spawnGrace is how long a started worker has to register before another may be
// started for the same kind.
var spawnGrace = 5 * time.Second

// maxSuccessors is how many workers in a row may be started by a worker that
// ended with an error. The count starts again when a job is done; until then
// an Add, Retry, Resume or Wake starts one worker and no more follow it.
const maxSuccessors = 3

// ensureWorker starts a worker unless one that knows kind is running or was
// just started. The check is a write transaction, as is a worker's decision to
// leave, so a job cannot arrive unseen while the last worker goes.
func (q *Queue) ensureWorker(ctx context.Context, kind string) error {
	_, err := q.startWorker(ctx, kind, false)
	return err
}

// Wake starts a worker if a job is due within Linger, or was left running by a
// worker that died, and no live worker knows its kind. Call it from any hook or
// timer: it is cheap when there is nothing to do. Jobs that waited because a
// worker crashed or was stopped are picked up this way.
func (q *Queue) Wake(ctx context.Context) error {
	if q == nil {
		return ErrUnavailable
	}
	return q.wake(ctx, false)
}

func (q *Queue) wake(ctx context.Context, successor bool) error {
	if len(q.o.Spawn) == 0 {
		return nil
	}
	kinds, err := q.waitingKinds(ctx)
	if err != nil {
		return err
	}
	for _, kind := range kinds {
		// One worker is enough: it runs every kind the program registers.
		if started, err := q.startWorker(ctx, kind, successor); err != nil || started {
			return err
		}
	}
	return nil
}

// waitingKinds lists the kinds with a job that a worker should be looking at:
// queued and due within Linger, or running under a worker that is gone.
func (q *Queue) waitingKinds(ctx context.Context) ([]string, error) {
	var kinds []string
	rows, err := q.db.QueryContext(ctx, `SELECT DISTINCT kind FROM jobs j WHERE state='queued' AND max(run_at, not_before) <= ?
		AND NOT EXISTS (SELECT 1 FROM settings s WHERE s.name = 'paused:' || j.kind)
		AND (key='' OR NOT EXISTS (SELECT 1 FROM jobs r WHERE r.state='running' AND r.kind=j.kind AND r.key=j.key))`,
		ms(q.o.Now().Add(q.o.Linger)))
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var kind string
		if err := rows.Scan(&kind); err != nil {
			rows.Close()
			return nil, err
		}
		kinds = append(kinds, kind)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	rows, err = q.db.QueryContext(ctx, `SELECT DISTINCT kind, worker FROM jobs WHERE state='running'`)
	if err != nil {
		return nil, err
	}
	type held struct{ kind, worker string }
	var running []held
	for rows.Next() {
		var h held
		if err := rows.Scan(&h.kind, &h.worker); err != nil {
			rows.Close()
			return nil, err
		}
		running = append(running, h)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	// Probed after the rows are read: the one connection is free again.
	for _, h := range running {
		if !slices.Contains(kinds, h.kind) && !q.workerAlive(h.worker) {
			kinds = append(kinds, h.kind)
		}
	}
	return kinds, nil
}

// startWorker is ensureWorker that says whether it started one. A successor is
// started by a worker that ended with an error: it does not wait out the grace
// of its own start, and only maxSuccessors of them may follow one another.
func (q *Queue) startWorker(ctx context.Context, kind string, successor bool) (bool, error) {
	if len(q.o.Spawn) == 0 {
		return false, nil
	}
	start := false
	marker := "spawn:" + kind
	err := write(ctx, q.db, func(tx *sql.Tx) error {
		rows, err := tx.Query(`SELECT id, kinds FROM workers`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id, kinds string
			if err := rows.Scan(&id, &kinds); err != nil {
				return err
			}
			var ks []string
			if json.Unmarshal([]byte(kinds), &ks) == nil && slices.Contains(ks, kind) && q.workerAlive(id) {
				return rows.Close()
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		var at string
		err = tx.QueryRow(`SELECT value FROM settings WHERE name=?`, marker).Scan(&at)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if v, _ := strconv.ParseInt(at, 10, 64); !successor && err == nil && time.Since(time.UnixMilli(v)).Abs() < spawnGrace {
			return nil
		}
		if successor {
			var n string
			err = tx.QueryRow(`SELECT value FROM settings WHERE name='successors'`).Scan(&n)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			chain, _ := strconv.Atoi(n)
			if chain >= maxSuccessors {
				return nil
			}
			if _, err := tx.Exec(`INSERT OR REPLACE INTO settings(name, value) VALUES('successors',?)`, strconv.Itoa(chain+1)); err != nil {
				return err
			}
		}
		start = true
		_, err = tx.Exec(`INSERT OR REPLACE INTO settings(name, value) VALUES(?,?)`, marker, strconv.FormatInt(time.Now().UnixMilli(), 10))
		return err
	})
	if err != nil || !start {
		return false, err
	}
	q.recordOrphans(ctx)
	if err := q.spawn(); err != nil {
		recordEvent(q.db, ms(q.o.Now()), EventFailedToStart, "", summarize(err.Error()), "")
		q.db.ExecContext(ctx, `DELETE FROM settings WHERE name=?`, marker)
		return false, fmt.Errorf("jobs: job is queued but no worker started: %w", err)
	}
	return true, nil
}

// spawn starts the worker command detached, with its output in a file of its
// own so that it holds none of the caller's pipes.
func (q *Queue) spawn() error {
	out, err := q.newOutput()
	if err != nil {
		return err
	}
	defer out.Close()
	cmd := exec.Command(q.o.Spawn[0], q.o.Spawn[1:]...)
	cmd.Stdout, cmd.Stderr = out, out
	cmd.Env = append(os.Environ(), outputEnv+"="+filepath.Base(out.Name()))
	detach(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	return cmd.Process.Release()
}
