package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// Queue is one program's job queue. A nil Queue is valid and unavailable.
type Queue struct {
	path string
	o    Options
	db   *sql.DB
	m    *machine

	mu    sync.RWMutex
	kinds map[string]registration
}

type registration struct {
	Kind
	fn func(context.Context, *runState) error
}

// Open opens or creates the queue at path, usually "jobs.db" beside the data it
// works on. The file must be on a local disk. On error the Queue is nil, and
// every method of a nil Queue returns ErrUnavailable.
func Open(path string, o Options) (*Queue, error) {
	o, err := o.withDefaults()
	if err != nil {
		return nil, err
	}
	if path, err = filepath.Abs(path); err != nil {
		return nil, err
	}
	db, err := openDB(path, queueMigrations)
	if err != nil {
		return nil, err
	}
	// The shared file is not needed to open a queue: it is opened when a limit
	// is first used, and listing the queue in it is best effort.
	m := newMachine(o.MachineDir, o.Now)
	m.rebuilt = func(aside string, cause error) {
		recordEvent(db, ms(o.Now()), EventSharedFileRebuilt, "",
			summarize("the shared file was damaged and set aside as "+aside+": "+cause.Error()), "")
	}
	m.register(path, o.Owner)
	return &Queue{path: path, o: o, db: db, m: m, kinds: map[string]registration{}}, nil
}

// Close closes the databases.
func (q *Queue) Close() error {
	if q == nil {
		return nil
	}
	return errors.Join(q.db.Close(), q.m.close())
}

// Path is the queue's database file.
func (q *Queue) Path() string {
	if q == nil {
		return ""
	}
	return q.path
}

// Handle registers the function that runs jobs of one kind. Register every kind
// before adding or working. It does nothing on a nil Queue.
func Handle[T any](q *Queue, kind string, fn func(context.Context, *Run[T]) error, k Kind) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.kinds[kind] = registration{Kind: k, fn: func(ctx context.Context, s *runState) error {
		r := &Run[T]{runState: s}
		if err := json.Unmarshal(s.args, &r.Args); err != nil {
			return Permanent(fmt.Errorf("jobs: arguments of %s: %w", kind, err))
		}
		return fn(ctx, r)
	}}
}

func (q *Queue) registered(kind string) (registration, bool) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	r, ok := q.kinds[kind]
	return r, ok
}

func (q *Queue) kindNames() []string {
	q.mu.RLock()
	defer q.mu.RUnlock()
	names := make([]string, 0, len(q.kinds))
	for n := range q.kinds {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// AddOption changes how one job is added.
type AddOption func(*addSpec)

type addSpec struct {
	key, trigger           string
	priority               *int
	delay, settle, maxWait time.Duration
}

// Key merges duplicates: at most one job of a kind and key is queued at a time.
func Key(k string) AddOption { return func(s *addSpec) { s.key = k } }

// Priority overrides the kind's priority.
func Priority(p int) AddOption { return func(s *addSpec) { s.priority = &p } }

// Delay holds the job back.
func Delay(d time.Duration) AddOption { return func(s *addSpec) { s.delay = d } }

// Settle waits until no job with the same key has been added for d, so a burst
// of edits becomes one run. It never waits longer than MaxWait.
func Settle(d time.Duration) AddOption { return func(s *addSpec) { s.settle = d } }

// MaxWait bounds Settle. Default ten times the settle delay.
func MaxWait(d time.Duration) AddOption { return func(s *addSpec) { s.maxWait = d } }

// Trigger records what asked for the job.
func Trigger(t string) AddOption { return func(s *addSpec) { s.trigger = t } }

// Add queues a job and makes sure a worker will run it. merged reports that a
// queued job with the same kind and key took the request. A non-nil error with
// a non-zero id means the job is queued but no worker could be started.
func (q *Queue) Add(ctx context.Context, kind string, args any, opts ...AddOption) (id int64, merged bool, err error) {
	if q == nil {
		return 0, false, ErrUnavailable
	}
	reg, ok := q.registered(kind)
	if !ok {
		return 0, false, fmt.Errorf("%w: %q", ErrUnknownKind, kind)
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return 0, false, err
	}
	var s addSpec
	for _, o := range opts {
		o(&s)
	}
	if s.priority == nil {
		s.priority = &reg.Priority
	}
	err = write(ctx, q.db, func(tx *sql.Tx) error {
		id, merged, err = q.insert(tx, kind, string(raw), s)
		return err
	})
	if err != nil {
		return 0, false, err
	}
	return id, merged, q.ensureWorker(ctx, kind)
}

func (q *Queue) insert(tx *sql.Tx, kind, args string, s addSpec) (int64, bool, error) {
	now := q.o.Now()
	settleAt := func(since time.Time) time.Time {
		wait := s.maxWait
		if wait <= 0 {
			wait = 10 * s.settle
		}
		at := now.Add(s.settle)
		if limit := since.Add(wait); limit.Before(at) {
			at = limit
		}
		return at
	}
	if s.key != "" {
		var id, runAt, since int64
		var priority int
		err := tx.QueryRow(`SELECT id, run_at, queued_since, priority FROM jobs WHERE state='queued' AND kind=? AND key=?`,
			kind, s.key).Scan(&id, &runAt, &since, &priority)
		switch {
		case err == nil:
			at := ms(now.Add(s.delay))
			if s.settle > 0 {
				at = ms(settleAt(fromMS(since)))
			} else {
				at = min(at, runAt)
			}
			// A saved place belongs to the arguments it was saved for.
			_, err = tx.Exec(`UPDATE jobs SET checkpoint = CASE WHEN args=? THEN checkpoint END, args=?, priority=?, run_at=?, trigger=? WHERE id=?`,
				args, args, max(priority, *s.priority), at, s.trigger, id)
			return id, true, err
		case !errors.Is(err, sql.ErrNoRows):
			return 0, false, err
		}
	}
	at := now.Add(s.delay)
	if s.settle > 0 {
		at = settleAt(now)
	}
	reg, _ := q.registered(kind)
	res, err := tx.Exec(`INSERT INTO jobs(kind, key, args, priority, state, run_at, queued_since, created, trigger, max_attempts) VALUES(?,?,?,?,'queued',?,?,?,?,?)`,
		kind, s.key, args, *s.priority, ms(at), ms(now), ms(now), s.trigger, reg.maxAttempts())
	if err != nil {
		return 0, false, err
	}
	id, err := res.LastInsertId()
	return id, false, err
}

type jobRow struct {
	id, runAt, notBefore, created int64
	kind, key, args, trigger      string
	priority, attempts, runNo     int
	maxAttempts                   int
	cancel                        bool
}

func loadRow(tx *sql.Tx, id int64) (r jobRow, state State, err error) {
	err = tx.QueryRow(`SELECT id, kind, key, args, trigger, priority, attempts, run_no, cancel, run_at, not_before, created, max_attempts, state FROM jobs WHERE id=?`, id).
		Scan(&r.id, &r.kind, &r.key, &r.args, &r.trigger, &r.priority, &r.attempts, &r.runNo, &r.cancel, &r.runAt, &r.notBefore, &r.created, &r.maxAttempts, &state)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return r, state, err
}

// requeue puts a job back in the queue. If a duplicate was added meanwhile the
// two become one, which keeps this job's id and attempt count and the
// duplicate's newer arguments: a bad job cannot retry forever.
func (q *Queue) requeue(tx *sql.Tx, r jobRow, attempts int, notBefore time.Time, lastError string) error {
	now := ms(q.o.Now())
	nb := int64(0)
	if !notBefore.IsZero() {
		nb = ms(notBefore)
	}
	args, priority, runAt, trigger := r.args, r.priority, int64(0), r.trigger
	if r.key != "" {
		var d jobRow
		err := tx.QueryRow(`SELECT id, args, priority, attempts, run_at, not_before, trigger FROM jobs WHERE state='queued' AND kind=? AND key=? AND id<>?`,
			r.kind, r.key, r.id).Scan(&d.id, &d.args, &d.priority, &d.attempts, &d.runAt, &d.notBefore, &d.trigger)
		switch {
		case err == nil:
			args, priority, runAt, trigger = d.args, max(priority, d.priority), d.runAt, d.trigger
			attempts, nb = max(attempts, d.attempts), max(nb, d.notBefore)
			if _, err := tx.Exec(`DELETE FROM jobs WHERE id=?`, d.id); err != nil {
				return err
			}
			if _, err := tx.Exec(`UPDATE runs SET job_id=? WHERE job_id=?`, r.id, d.id); err != nil {
				return err
			}
		case !errors.Is(err, sql.ErrNoRows):
			return err
		}
	}
	_, err := tx.Exec(`UPDATE jobs SET state='queued', checkpoint = CASE WHEN args=? THEN checkpoint END, args=?, priority=?, trigger=?,
		run_at=?, not_before=?, queued_since=?, attempts=?, cancel=0, worker='', finished=0, last_error=? WHERE id=?`,
		args, args, priority, trigger, runAt, nb, now, attempts, lastError, r.id)
	return err
}

func (q *Queue) finish(tx *sql.Tx, id int64, state State, lastError string) error {
	_, err := tx.Exec(`UPDATE jobs SET state=?, finished=?, worker='', cancel=0, last_error=? WHERE id=?`, state, ms(q.o.Now()), lastError, id)
	return err
}

// Cancel stops a job. A queued job is cancelled at once; a running one is asked
// to stop through its context.
func (q *Queue) Cancel(ctx context.Context, id int64) error {
	if q == nil {
		return ErrUnavailable
	}
	return write(ctx, q.db, func(tx *sql.Tx) error {
		_, state, err := loadRow(tx, id)
		switch {
		case err != nil:
			return err
		case state == Queued:
			return q.finish(tx, id, Cancelled, "")
		case state == Running:
			_, err = tx.Exec(`UPDATE jobs SET cancel=1 WHERE id=?`, id)
			return err
		}
		return fmt.Errorf("%w: job %d is %s", ErrState, id, state)
	})
}

// Retry queues a failed or cancelled job again with a fresh attempt count.
func (q *Queue) Retry(ctx context.Context, id int64) error {
	if q == nil {
		return ErrUnavailable
	}
	var kind string
	err := write(ctx, q.db, func(tx *sql.Tx) error {
		r, state, err := loadRow(tx, id)
		if err != nil {
			return err
		}
		if state != Failed && state != Cancelled {
			return fmt.Errorf("%w: job %d is %s", ErrState, id, state)
		}
		kind = r.kind
		return q.requeue(tx, r, 0, time.Time{}, "")
	})
	if err != nil {
		return err
	}
	return q.ensureWorker(ctx, kind)
}

// Pause stops jobs of a kind from starting. Running ones finish.
func (q *Queue) Pause(ctx context.Context, kind string) error {
	if q == nil {
		return ErrUnavailable
	}
	_, err := q.db.ExecContext(ctx, `INSERT OR REPLACE INTO settings(name, value) VALUES(?, '1')`, "paused:"+kind)
	return err
}

// Resume undoes Pause.
func (q *Queue) Resume(ctx context.Context, kind string) error {
	if q == nil {
		return ErrUnavailable
	}
	if _, err := q.db.ExecContext(ctx, `DELETE FROM settings WHERE name=?`, "paused:"+kind); err != nil {
		return err
	}
	return q.ensureWorker(ctx, kind)
}

// SetLimit sets a shared limit for every program on the machine.
func (q *Queue) SetLimit(ctx context.Context, name string, l Limit) error {
	if q == nil {
		return ErrUnavailable
	}
	return q.m.setLimit(ctx, name, l)
}

// Filter selects jobs. The zero value selects the newest 200 of all.
type Filter struct {
	States []State
	Kind   string
	Limit  int
}

const jobColumns = `id, kind, key, args, state, priority, attempts, trigger, last_error, progress_done, progress_total,
	created, not_before, finished, cancel, progress_at`

func (q *Queue) scanJob(row interface{ Scan(...any) error }) (j Job, err error) {
	var args string
	var created, notBefore, finished, progressAt int64
	err = row.Scan(&j.ID, &j.Kind, &j.Key, &args, &j.State, &j.Priority, &j.Attempts, &j.Trigger, &j.Error,
		&j.ProgressDone, &j.ProgressTotal, &created, &notBefore, &finished, &j.CancelAsked, &progressAt)
	j.Args = json.RawMessage(args)
	j.Created, j.NotBefore, j.Finished = fromMS(created), fromMS(notBefore), fromMS(finished)
	j.Stalled = j.State == Running && q.o.Now().Sub(fromMS(progressAt)) > q.o.StallAfter
	return j, err
}

// Jobs lists jobs, newest first.
func (q *Queue) Jobs(ctx context.Context, f Filter) ([]Job, error) {
	if q == nil {
		return nil, ErrUnavailable
	}
	where, args := []string{"1"}, []any{}
	if len(f.States) > 0 {
		where = append(where, "state IN (?"+strings.Repeat(",?", len(f.States)-1)+")")
		for _, s := range f.States {
			args = append(args, s)
		}
	}
	if f.Kind != "" {
		where, args = append(where, "kind=?"), append(args, f.Kind)
	}
	if f.Limit <= 0 {
		f.Limit = 200
	}
	rows, err := q.db.QueryContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE `+strings.Join(where, " AND ")+` ORDER BY id DESC LIMIT ?`, append(args, f.Limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Job
	for rows.Next() {
		j, err := q.scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// Get returns one job.
func (q *Queue) Get(ctx context.Context, id int64) (Job, error) {
	if q == nil {
		return Job{}, ErrUnavailable
	}
	j, err := q.scanJob(q.db.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return j, err
}

// Runs lists the attempts at a job, oldest first.
func (q *Queue) Runs(ctx context.Context, id int64) ([]RunRecord, error) {
	if q == nil {
		return nil, ErrUnavailable
	}
	rows, err := q.db.QueryContext(ctx, `SELECT job_id, number, trigger, started, finished, outcome, error, log FROM runs WHERE job_id=? ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RunRecord
	for rows.Next() {
		var r RunRecord
		var started, finished int64
		if err := rows.Scan(&r.JobID, &r.Number, &r.Trigger, &started, &finished, &r.Outcome, &r.Error, &r.Log); err != nil {
			return nil, err
		}
		r.Started, r.Finished = fromMS(started), fromMS(finished)
		out = append(out, r)
	}
	return out, rows.Err()
}
