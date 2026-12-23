package jobs

import (
	"encoding/json"
	"errors"
	"time"
)

// State is where a job is in its life.
type State string

// The five states of a job.
const (
	Queued    State = "queued"
	Running   State = "running"
	Done      State = "done"
	Failed    State = "failed"
	Cancelled State = "cancelled"
)

// Errors returned by a Queue.
var (
	// ErrUnavailable is returned by every method of a nil Queue, so that a
	// program whose queue could not be opened can carry on without one.
	ErrUnavailable = errors.New("jobs: queue unavailable")
	ErrUnknownKind = errors.New("jobs: no handler is registered for this kind")
	ErrNotFound    = errors.New("jobs: no such job")
	ErrState       = errors.New("jobs: the job is not in a state that allows this")
	// ErrLost means this run no longer owns the job: its result will be refused.
	ErrLost = errors.New("jobs: this run no longer owns the job")
	// ErrNewerSchema means the database was made by a release this one cannot use.
	ErrNewerSchema = errors.New("jobs: database was made by a newer, incompatible release")
)

// Kind describes one type of job.
type Kind struct {
	// Limit names a shared limit (for example a model server). Programs that
	// use the same name take turns. Empty means no limit.
	Limit string
	// Priority orders jobs; higher runs first.
	Priority int
	// MaxAttempts is how often a job is tried before it is failed. Default 5.
	MaxAttempts int
	// Timeout ends one run through its context. Zero means none.
	Timeout time.Duration
	// Backoff is the delay before attempt n+1. Default 1s, 4s, 16s, ... up to 1h.
	Backoff func(attempt int) time.Duration
	// Then names a kind to queue, with the same key and arguments, when a job
	// of this kind is done.
	Then string
}

func (k Kind) maxAttempts() int {
	if k.MaxAttempts > 0 {
		return k.MaxAttempts
	}
	return 5
}

func (k Kind) backoff(attempt int) time.Duration {
	if k.Backoff != nil {
		return k.Backoff(attempt)
	}
	d := time.Second
	for i := 1; i < attempt && d < time.Hour; i++ {
		d *= 4
	}
	return min(d, time.Hour)
}

// Job is a job as listed by Jobs and Get.
type Job struct {
	ID            int64           `json:"id"`
	Kind          string          `json:"kind"`
	Key           string          `json:"key,omitempty"`
	Args          json.RawMessage `json:"args"`
	State         State           `json:"state"`
	Priority      int             `json:"priority"`
	Attempts      int             `json:"attempts"`
	Trigger       string          `json:"trigger,omitempty"`
	Error         string          `json:"error,omitempty"`
	ProgressDone  int             `json:"progress_done"`
	ProgressTotal int             `json:"progress_total"`
	Created       time.Time       `json:"created"`
	NotBefore     time.Time       `json:"not_before,omitzero"`
	Finished      time.Time       `json:"finished,omitzero"`
	CancelAsked   bool            `json:"cancel_asked,omitempty"`
	// Stalled is set on a running job that has reported nothing for a while.
	Stalled bool `json:"stalled,omitempty"`
}

// RunRecord is one attempt at a job.
type RunRecord struct {
	JobID    int64     `json:"job_id"`
	Number   int       `json:"number"`
	Trigger  string    `json:"trigger,omitempty"`
	Started  time.Time `json:"started"`
	Finished time.Time `json:"finished,omitzero"`
	// Outcome is running, done, retry, failed, cancelled, waiting, gave way,
	// stopped, crashed or stale.
	Outcome string `json:"outcome"`
	Error   string `json:"error,omitempty"`
	Log     string `json:"log,omitempty"`
}

// Limit is how a shared limit is enforced across every program on the machine.
type Limit struct {
	// Concurrent is how many jobs may hold the limit at once. Default 1.
	Concurrent int
	// Every is the least time between two starts. Zero means no rate limit.
	Every time.Duration
}

type waitError struct {
	err   error
	after time.Duration
}

func (e *waitError) Error() string { return e.err.Error() }
func (e *waitError) Unwrap() error { return e.err }

// Wait marks err as "not the job's fault", such as a server that is down: the
// job is tried again after the delay and the attempt is not counted.
func Wait(err error, after time.Duration) error {
	if err == nil {
		return nil
	}
	return &waitError{err, after}
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks err as one that no retry can fix: the job fails at once.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

var errGiveWay = errors.New("jobs: gave way to more urgent work")
