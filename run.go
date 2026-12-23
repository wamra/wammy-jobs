package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

// Run is one attempt at a job, as its handler sees it.
type Run[T any] struct {
	// Args are the arguments the job was added with.
	Args T
	*runState
}

type runState struct {
	q         *Queue
	id        int64
	key       string
	number    int
	attempt   int
	effective int
	limit     string
	args      []byte
	started   time.Time
}

// ID is the job's id.
func (r *runState) ID() int64 { return r.id }

// Key is the job's merge key.
func (r *runState) Key() string { return r.key }

// Attempt counts from 1.
func (r *runState) Attempt() int { return r.attempt }

// Progress records how far the run has come.
func (r *runState) Progress(done, total int) {
	r.q.db.Exec(`UPDATE jobs SET progress_done=?, progress_total=?, progress_at=? WHERE id=? AND run_no=? AND state='running'`,
		done, total, ms(r.q.o.Now()), r.id, r.number)
}

// Save keeps the run's place, so that a later attempt does not start over.
// ErrLost means another run owns the job and this one should stop.
func (r *runState) Save(ctx context.Context, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	res, err := r.q.db.ExecContext(ctx, `UPDATE jobs SET checkpoint=?, progress_at=? WHERE id=? AND run_no=? AND state='running'`,
		string(raw), ms(r.q.o.Now()), r.id, r.number)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return ErrLost
	}
	return nil
}

// Load reads the place saved by an earlier attempt and reports whether there
// was one.
func (r *runState) Load(ctx context.Context, v any) (bool, error) {
	var raw sql.NullString
	if err := r.q.db.QueryRowContext(ctx, `SELECT checkpoint FROM jobs WHERE id=?`, r.id).Scan(&raw); err != nil {
		return false, err
	}
	if !raw.Valid {
		return false, nil
	}
	return true, json.Unmarshal([]byte(raw.String), v)
}

// ShouldGiveWay reports that more urgent work is waiting for the limit this job
// holds. Ask between items, Save, and return GiveWay().
func (r *runState) ShouldGiveWay() bool {
	if r.limit == "" || r.q.o.Now().Sub(r.started) < r.q.o.MinSlice {
		return false
	}
	if r.q.m.urgentWaiter(r.limit, r.effective) {
		return true
	}
	c, err := r.q.candidates(context.Background(), r.q.kindNames())
	if err != nil {
		return false
	}
	for _, j := range c {
		if reg, ok := r.q.registered(j.kind); ok && reg.Limit == r.limit && j.effective > r.effective {
			return true
		}
	}
	return false
}

// GiveWay is returned by a handler to step aside. The job goes back to the
// queue with its saved place and the attempt is not counted.
func (r *runState) GiveWay() error { return errGiveWay }
