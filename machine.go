package jobs

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/wamra/wammy-jobs/internal/filelock"
)

// machine is machine.db: the shared limits and the list of queues.
type machine struct {
	db  *sql.DB
	now func() time.Time
}

func openMachine(dir string, now func() time.Time) (*machine, error) {
	db, err := openDB(filepath.Join(dir, "machine.db"), machineSchema, schemaVersion)
	if err != nil {
		return nil, err
	}
	return &machine{db, now}, nil
}

// QueueInfo is one queue known on this machine.
type QueueInfo struct {
	Path  string    `json:"path"`
	Owner string    `json:"owner"`
	Seen  time.Time `json:"seen"`
}

// Queues lists every queue that has been opened on this machine and still
// exists. An empty machineDir means the default.
func Queues(ctx context.Context, machineDir string) ([]QueueInfo, error) {
	o, err := Options{MachineDir: machineDir}.withDefaults()
	if err != nil {
		return nil, err
	}
	m, err := openMachine(o.MachineDir, o.Now)
	if err != nil {
		return nil, err
	}
	defer m.db.Close()
	rows, err := m.db.QueryContext(ctx, `SELECT path, owner, seen FROM queues ORDER BY path`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []QueueInfo
	for rows.Next() {
		var i QueueInfo
		var seen int64
		if err := rows.Scan(&i.Path, &i.Owner, &seen); err != nil {
			return nil, err
		}
		i.Seen = fromMS(seen)
		if _, err := os.Stat(i.Path); err == nil {
			out = append(out, i)
		}
	}
	return out, rows.Err()
}

func (m *machine) register(path, owner string) error {
	_, err := m.db.Exec(`INSERT INTO queues(path, owner, seen) VALUES(?,?,?)
		ON CONFLICT(path) DO UPDATE SET owner=CASE WHEN excluded.owner='' THEN owner ELSE excluded.owner END, seen=excluded.seen`, path, owner, ms(m.now()))
	return err
}

func (m *machine) setLimit(ctx context.Context, name string, l Limit) error {
	_, err := m.db.ExecContext(ctx, `INSERT INTO limits(name, concurrent, every_ms) VALUES(?,?,?)
		ON CONFLICT(name) DO UPDATE SET concurrent=excluded.concurrent, every_ms=excluded.every_ms`,
		name, max(l.Concurrent, 1), l.Every.Milliseconds())
	return err
}

// A worker's lock file is <queue>.workers/<id>.lock, where the id is 16 hex
// digits. Paths and ids read from a database are data that another program
// wrote: one that does not have this shape is never opened.
const workersSuffix = ".workers"

func validWorkerID(id string) bool {
	if len(id) != 16 {
		return false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func validLockPath(path string) bool {
	name, ok := strings.CutSuffix(filepath.Base(path), ".lock")
	return ok && validWorkerID(name) && filepath.IsAbs(path) && strings.HasSuffix(filepath.Dir(path), workersSuffix)
}

// alive reports whether the process that owns lockfile still runs: the
// operating system drops its lock when it dies. It only reads: nothing is
// created, written or removed.
func alive(lockfile string) bool {
	if !validLockPath(lockfile) {
		return false
	}
	// Another probe holds the lock for an instant, so ask more than once.
	for i := 0; i < 3; i++ {
		held, err := filelock.Probe(lockfile)
		switch {
		case errors.Is(err, os.ErrNotExist), errors.Is(err, filelock.ErrSymlink):
			return false
		case err != nil:
			return true // unreadable: never take work from a doubtful owner
		case !held:
			return false
		}
		time.Sleep(100 * time.Microsecond)
	}
	return true
}

// prune removes holders and waiters of name whose process is gone.
func prune(tx *sql.Tx, name string) error {
	for _, table := range []string{"holders", "waiting"} {
		rows, err := tx.Query(`SELECT holder, lockfile FROM `+table+` WHERE name=?`, name)
		if err != nil {
			return err
		}
		var dead []string
		for rows.Next() {
			var h, lf string
			if err := rows.Scan(&h, &lf); err != nil {
				rows.Close()
				return err
			}
			if !alive(lf) {
				dead = append(dead, h)
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		for _, h := range dead {
			if _, err := tx.Exec(`DELETE FROM `+table+` WHERE name=? AND holder=?`, name, h); err != nil {
				return err
			}
		}
	}
	return nil
}

// acquire takes a place in the limit, or records that waiter is in line.
func (m *machine) acquire(ctx context.Context, name, holder, waiter, lockfile string, priority int) (ok bool, err error) {
	err = write(ctx, m.db, func(tx *sql.Tx) error {
		if err := prune(tx, name); err != nil {
			return err
		}
		now := ms(m.now())
		concurrent, every, nextAt := 1, int64(0), int64(0)
		err := tx.QueryRow(`SELECT concurrent, every_ms, next_at FROM limits WHERE name=?`, name).Scan(&concurrent, &every, &nextAt)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var held, ahead int
		if err := tx.QueryRow(`SELECT count(*) FROM holders WHERE name=?`, name).Scan(&held); err != nil {
			return err
		}
		since := now
		err = tx.QueryRow(`SELECT since FROM waiting WHERE name=? AND holder=?`, name, waiter).Scan(&since)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err := tx.QueryRow(`SELECT count(*) FROM waiting WHERE name=? AND holder<>? AND (priority>? OR (priority=? AND since<?))`,
			name, waiter, priority, priority, since).Scan(&ahead); err != nil {
			return err
		}
		if held >= concurrent || (every > 0 && now < nextAt) || ahead >= concurrent-held {
			_, err := tx.Exec(`INSERT INTO waiting(name, holder, lockfile, priority, since) VALUES(?,?,?,?,?)
				ON CONFLICT(name, holder) DO UPDATE SET priority=excluded.priority`, name, waiter, lockfile, priority, since)
			return err
		}
		ok = true
		if _, err := tx.Exec(`INSERT OR REPLACE INTO holders(name, holder, lockfile, since) VALUES(?,?,?,?)`, name, holder, lockfile, now); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM waiting WHERE name=? AND holder=?`, name, waiter); err != nil {
			return err
		}
		if every > 0 {
			_, err := tx.Exec(`UPDATE limits SET next_at=? WHERE name=?`, now+every, name)
			return err
		}
		return nil
	})
	return ok, err
}

func (m *machine) release(name, holder string) {
	m.db.Exec(`DELETE FROM holders WHERE name=? AND holder=?`, name, holder)
}

// stopWaiting takes waiter out of every line except those in keep.
func (m *machine) stopWaiting(waiter string, keep map[string]bool) {
	rows, err := m.db.Query(`SELECT name FROM waiting WHERE holder=?`, waiter)
	if err != nil {
		return
	}
	var drop []string
	for rows.Next() {
		var n string
		if rows.Scan(&n) == nil && !keep[n] {
			drop = append(drop, n)
		}
	}
	rows.Close()
	for _, n := range drop {
		m.db.Exec(`DELETE FROM waiting WHERE name=? AND holder=?`, n, waiter)
	}
}

// urgentWaiter reports whether a live waiter for name outranks priority.
func (m *machine) urgentWaiter(name string, priority int) bool {
	rows, err := m.db.Query(`SELECT lockfile FROM waiting WHERE name=? AND priority>?`, name, priority)
	if err != nil {
		return false
	}
	var files []string
	for rows.Next() {
		var lf string
		if rows.Scan(&lf) == nil {
			files = append(files, lf)
		}
	}
	rows.Close()
	for _, f := range files {
		if alive(f) {
			return true
		}
	}
	return false
}

func ms(t time.Time) int64 { return t.UnixMilli() }

func fromMS(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v)
}
