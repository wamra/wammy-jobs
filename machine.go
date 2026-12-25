package jobs

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ncruces/go-sqlite3"

	"github.com/wamra/wammy-jobs/internal/filelock"
)

// machine is machine.db: the shared limits and the list of queues. It is
// opened when a limit is first used, so a queue that uses none does not depend
// on it. Everything in it is rebuilt as programs run: who holds a limit now,
// the limit settings and the list of queues. A damaged file is therefore set
// aside and a new one is made.
type machine struct {
	dir string
	now func() time.Time
	// rebuilt, if set, is told when a damaged file was set aside.
	rebuilt func(aside string, cause error)

	mu sync.Mutex
	db *sql.DB
	// was is the file db was opened on. Another program may set a damaged
	// file aside while this one still holds it open: the path then names a
	// different file, and this handle must not be used any more.
	was os.FileInfo
}

// keptAsides is how many damaged files stay beside the shared file.
const keptAsides = 3

// current drops the handle if the path no longer names the file it was opened
// on. The caller holds m.mu.
func (m *machine) current() {
	if m.db == nil {
		return
	}
	if now, err := os.Stat(m.file()); err != nil || !os.SameFile(m.was, now) {
		m.db.Close()
		m.db = nil
	}
}

func newMachine(dir string, now func() time.Time) *machine {
	return &machine{dir: dir, now: now}
}

func (m *machine) file() string { return filepath.Join(m.dir, "machine.db") }

// damaged reports that err says the file is not a usable database.
func damaged(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, sqlite3.NOTADB) || errors.Is(err, sqlite3.CORRUPT) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "not a database") || strings.Contains(msg, "malformed")
}

// open returns the database, opening it on first use and rebuilding it if it
// is damaged.
func (m *machine) open() (*sql.DB, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current(); m.db != nil {
		return m.db, nil
	}
	db, err := openDB(m.file(), machineMigrations)
	if damaged(err) {
		if err = m.rebuild(err); err == nil {
			db, err = openDB(m.file(), machineMigrations)
		}
	}
	if err != nil {
		return nil, err
	}
	if m.was, err = os.Stat(m.file()); err != nil {
		db.Close()
		return nil, err
	}
	m.db = db
	return db, nil
}

// opened returns the database if this program has used it, else nil.
func (m *machine) opened() *sql.DB {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.current()
	return m.db
}

func (m *machine) close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil
	}
	err := m.db.Close()
	m.db = nil
	return err
}

// do runs fn on the database. If fn finds the file damaged, the file is
// rebuilt and fn runs once more.
func (m *machine) do(fn func(*sql.DB) error) error {
	db, err := m.open()
	if err != nil {
		return err
	}
	if err = fn(db); !damaged(err) {
		return err
	}
	m.mu.Lock()
	if m.db == db { // nobody reopened it meanwhile
		m.db.Close()
		m.db = nil
		if rerr := m.rebuild(err); rerr != nil {
			m.mu.Unlock()
			return errors.Join(err, rerr)
		}
	}
	m.mu.Unlock()
	if db, err = m.open(); err != nil {
		return err
	}
	return fn(db)
}

// rebuild sets a damaged machine.db aside. One program at a time: the others
// wait, look again and find the new file. The caller holds m.mu and has closed
// its own handle.
func (m *machine) rebuild(cause error) error {
	path := m.file()
	var lock *filelock.Lock
	var err error
	for i := 0; ; i++ {
		if lock, err = filelock.Try(path + ".rebuild.lock"); err == nil {
			break
		}
		if !errors.Is(err, filelock.ErrLocked) || i >= 200 {
			return fmt.Errorf("jobs: %s is damaged and could not be set aside: %w", path, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer lock.Release()
	// Another program may have set it aside already: only a file that is
	// still damaged is moved.
	if db, err := openDBWith(path, machineMigrations, 2000, 100); err == nil {
		var result string
		err = db.QueryRow(`PRAGMA quick_check`).Scan(&result)
		db.Close()
		if err == nil && result == "ok" {
			return nil
		}
	} else if !damaged(err) {
		return err
	}
	aside := path + ".damaged-" + strconv.FormatInt(time.Now().UnixMilli(), 10)
	if err := os.Rename(path, aside); err != nil {
		return fmt.Errorf("jobs: %s is damaged and could not be set aside: %w", path, err)
	}
	for _, side := range []string{"-wal", "-shm"} {
		if err := os.Rename(path+side, aside+side); err != nil && !errors.Is(err, os.ErrNotExist) {
			os.Remove(path + side) // a new database must not read the old one's journal
		}
	}
	// Keep the newest few: a file that keeps being damaged must not fill the folder.
	if old, _ := filepath.Glob(path + ".damaged-*"); len(old) > 0 {
		var mains []string
		for _, p := range old {
			if !strings.HasSuffix(p, "-wal") && !strings.HasSuffix(p, "-shm") {
				mains = append(mains, p)
			}
		}
		slices.Sort(mains) // the name ends in the time, so this is oldest first
		for i := 0; i < len(mains)-keptAsides; i++ {
			for _, side := range []string{"", "-wal", "-shm"} {
				os.Remove(mains[i] + side)
			}
		}
	}
	if m.rebuilt != nil {
		m.rebuilt(filepath.Base(aside), cause)
	}
	return nil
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
	m := newMachine(o.MachineDir, o.Now)
	db, err := m.open()
	if err != nil {
		return nil, err
	}
	defer m.close()
	rows, err := db.QueryContext(ctx, `SELECT path, owner, seen FROM queues ORDER BY path`)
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

// registerWait is how long Open may spend adding the queue to the list.
const registerWait = 50

// register adds the queue to the machine's list for dashboards. It is done on
// a connection of its own that gives up quickly, and its failure is not the
// caller's: a queue opens and works without being listed, and the next Open
// tries again.
func (m *machine) register(path, owner string) {
	db, err := openDBWith(m.file(), machineMigrations, registerWait, 1)
	if damaged(err) {
		m.mu.Lock()
		err = m.rebuild(err)
		m.mu.Unlock()
		if err == nil {
			db, err = openDBWith(m.file(), machineMigrations, registerWait, 1)
		}
	}
	if err != nil {
		return
	}
	defer db.Close()
	db.Exec(`INSERT INTO queues(path, owner, seen) VALUES(?,?,?)
		ON CONFLICT(path) DO UPDATE SET owner=CASE WHEN excluded.owner='' THEN owner ELSE excluded.owner END, seen=excluded.seen`, path, owner, ms(m.now()))
}

func (m *machine) setLimit(ctx context.Context, name string, l Limit) error {
	return m.do(func(db *sql.DB) error {
		_, err := db.ExecContext(ctx, `INSERT INTO limits(name, concurrent, every_ms) VALUES(?,?,?)
			ON CONFLICT(name) DO UPDATE SET concurrent=excluded.concurrent, every_ms=excluded.every_ms`,
			name, max(l.Concurrent, 1), l.Every.Milliseconds())
		return err
	})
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
	err = m.do(func(db *sql.DB) error {
		ok = false
		return m.acquireIn(ctx, db, &ok, name, holder, waiter, lockfile, priority)
	})
	return ok, err
}

func (m *machine) acquireIn(ctx context.Context, db *sql.DB, got *bool, name, holder, waiter, lockfile string, priority int) error {
	ok := false
	err := write(ctx, db, func(tx *sql.Tx) error {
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
	*got = ok && err == nil
	return err
}

func (m *machine) release(name, holder string) {
	if db := m.opened(); db != nil {
		db.Exec(`DELETE FROM holders WHERE name=? AND holder=?`, name, holder)
	}
}

// stopWaiting takes waiter out of every line except those in keep.
func (m *machine) stopWaiting(waiter string, keep map[string]bool) {
	db := m.opened()
	if db == nil {
		return // this program never stood in a line
	}
	rows, err := db.Query(`SELECT name FROM waiting WHERE holder=?`, waiter)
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
		db.Exec(`DELETE FROM waiting WHERE name=? AND holder=?`, n, waiter)
	}
}

// urgentWaiter reports whether a live waiter for name outranks priority.
func (m *machine) urgentWaiter(name string, priority int) bool {
	db := m.opened()
	if db == nil {
		return false
	}
	rows, err := db.Query(`SELECT lockfile FROM waiting WHERE name=? AND priority>?`, name, priority)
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
