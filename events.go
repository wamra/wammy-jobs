package jobs

import (
	"context"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Event is something that happened to a worker rather than to a job: it died,
// never started, or stopped with an error. The database keeps one line of what
// the worker printed; the rest stays in its output file.
type Event struct {
	ID      int64     `json:"id"`
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"`
	Worker  string    `json:"worker,omitempty"`
	Summary string    `json:"summary,omitempty"`
	// Output is the name of the worker's output file in <queue>.workers, if
	// it had one.
	Output string `json:"output,omitempty"`
}

// The kinds of Event.
const (
	// EventCrashed: a worker died. It is recorded by the next worker.
	EventCrashed = "crashed"
	// EventFailedToStart: a started worker printed something and never
	// reached the queue. It is recorded by the next worker or the next start.
	EventFailedToStart = "failed to start"
	// EventStopped: Work returned an error.
	EventStopped = "stopped with an error"
	// EventSharedFileRebuilt: the machine's shared file was damaged; it was
	// set aside and a new one was made. No worker is named.
	EventSharedFileRebuilt = "shared file rebuilt"
)

const eventsSchema = `
CREATE TABLE IF NOT EXISTS worker_events (
  id      INTEGER PRIMARY KEY AUTOINCREMENT,
  at      INTEGER NOT NULL,
  kind    TEXT NOT NULL,
  worker  TEXT NOT NULL DEFAULT '',
  summary TEXT NOT NULL DEFAULT '',
  output  TEXT NOT NULL DEFAULT ''
);
`

// orphanAge is how long an output file may sit unclaimed before its worker is
// taken to have failed to start.
var orphanAge = 10 * time.Second

// Events lists worker events, newest first. A limit of zero means 200.
func (q *Queue) Events(ctx context.Context, limit int) ([]Event, error) {
	if q == nil {
		return nil, ErrUnavailable
	}
	if limit <= 0 {
		limit = 200
	}
	rows, err := q.db.QueryContext(ctx, `SELECT id, at, kind, worker, summary, output FROM worker_events ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		var at int64
		if err := rows.Scan(&e.ID, &at, &e.Kind, &e.Worker, &e.Summary, &e.Output); err != nil {
			return nil, err
		}
		e.At = fromMS(at)
		out = append(out, e)
	}
	return out, rows.Err()
}

type execer interface {
	Exec(query string, args ...any) (sql.Result, error)
}

func recordEvent(db execer, at int64, kind, worker, summary, output string) error {
	_, err := db.Exec(`INSERT INTO worker_events(at, kind, worker, summary, output) VALUES(?,?,?,?,?)`, at, kind, worker, summary, output)
	return err
}

// summarize is the one line that says most about why a program stopped: the
// last line that starts a Go panic or fatal error, else the last line with
// text in it. It is kept short.
func summarize(text string) string {
	last, cause := "", ""
	for _, line := range strings.Split(text, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			last = line
			if strings.HasPrefix(line, "panic:") || strings.HasPrefix(line, "fatal error:") {
				cause = line
			}
		}
	}
	if cause != "" {
		last = cause
	}
	if r := []rune(last); len(r) > 200 {
		last = string(r[:200])
	}
	return last
}

// outputSummary summarizes the end of a worker's output file. The name comes
// from a database or a folder listing: only an ordinary file with the shape of
// an output name is read.
func (q *Queue) outputSummary(name string) string {
	if !validOutputName(name) {
		return ""
	}
	path := filepath.Join(q.path+workersSuffix, name)
	if fi, err := os.Lstat(path); err != nil || !fi.Mode().IsRegular() {
		return ""
	}
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	const tail = 64 << 10
	if fi, err := f.Stat(); err == nil && fi.Size() > tail {
		f.Seek(-tail, io.SeekEnd)
	}
	text, _ := io.ReadAll(io.LimitReader(f, tail))
	return summarize(string(text))
}

// recordOrphans records workers that were started, printed something and never
// reached the queue. It is best effort: a failure here must not stop a job.
func (q *Queue) recordOrphans(ctx context.Context) {
	dir := q.path + workersSuffix
	list, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	var names []string
	for _, entry := range list {
		fi, err := entry.Info()
		if err == nil && validOutputName(entry.Name()) && fi.Mode().IsRegular() && fi.Size() > 0 && time.Since(fi.ModTime()) > orphanAge {
			names = append(names, entry.Name())
		}
	}
	known := func(db interface {
		QueryRow(string, ...any) *sql.Row
	}, name string) bool {
		var n int
		err := db.QueryRow(`SELECT (SELECT count(*) FROM worker_events WHERE output=?) + (SELECT count(*) FROM settings WHERE name LIKE 'output:%' AND value=?)`, name, name).Scan(&n)
		return err != nil || n > 0
	}
	var fresh []string
	for _, name := range names {
		if !known(q.db, name) {
			fresh = append(fresh, name)
		}
	}
	if len(fresh) == 0 {
		return
	}
	write(ctx, q.db, func(tx *sql.Tx) error {
		for _, name := range fresh {
			if known(tx, name) {
				continue
			}
			if err := recordEvent(tx, ms(q.o.Now()), EventFailedToStart, "", q.outputSummary(name), name); err != nil {
				return err
			}
		}
		return nil
	})
}
