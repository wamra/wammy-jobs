package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"time"
)

// spawnGrace is how long a started worker has to register before another may be
// started for the same kind.
const spawnGrace = 5 * time.Second

func (q *Queue) logPath() string { return q.path + ".worker.log" }

// ensureWorker starts a worker unless one that knows kind is running or was
// just started. The check is a write transaction, as is a worker's decision to
// leave, so a job cannot arrive unseen while the last worker goes.
func (q *Queue) ensureWorker(ctx context.Context, kind string) error {
	if len(q.o.Spawn) == 0 {
		return nil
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
		if v, _ := strconv.ParseInt(at, 10, 64); err == nil && time.Since(time.UnixMilli(v)).Abs() < spawnGrace {
			return nil
		}
		start = true
		_, err = tx.Exec(`INSERT OR REPLACE INTO settings(name, value) VALUES(?,?)`, marker, strconv.FormatInt(time.Now().UnixMilli(), 10))
		return err
	})
	if err != nil || !start {
		return err
	}
	if err := q.spawn(); err != nil {
		q.db.ExecContext(ctx, `DELETE FROM settings WHERE name=?`, marker)
		return fmt.Errorf("jobs: job is queued but no worker started: %w", err)
	}
	return nil
}

// spawn starts the worker command detached, with its output in a log file so
// that it holds none of the caller's pipes.
func (q *Queue) spawn() error {
	flags := os.O_CREATE | os.O_WRONLY | os.O_APPEND
	if fi, err := os.Stat(q.logPath()); err == nil && fi.Size() > 1<<20 {
		flags |= os.O_TRUNC
	}
	log, err := os.OpenFile(q.logPath(), flags, 0o600)
	if err != nil {
		return err
	}
	defer log.Close()
	cmd := exec.Command(q.o.Spawn[0], q.o.Spawn[1:]...)
	cmd.Stdout, cmd.Stderr = log, log
	detach(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	return cmd.Process.Release()
}
