package jobs

import (
	"os"
	"path/filepath"
	"time"
)

// Options configures a Queue. The zero value is usable.
type Options struct {
	// Owner names the program that owns this queue, for dashboards.
	Owner string
	// MachineDir holds what all programs share (limits and the list of
	// queues). Default: $WAMMY_JOBS_HOME, else <user config dir>/wammy-jobs.
	MachineDir string
	// Spawn is the command that runs a worker for this queue, usually this
	// program's own "work" subcommand. It is started detached when a job is
	// added and no worker is running. Empty means the program calls Work itself.
	Spawn []string
	// Linger is how long a worker waits for a job that is not yet due before
	// it leaves. Default 2m, which covers the default retry delays. A job due
	// later than this waits for the next worker.
	Linger time.Duration
	// Poll is how often a worker looks for new work and cancel requests.
	// Default 200ms.
	Poll time.Duration
	// History is how long finished jobs are kept. Default 14 days.
	History time.Duration
	// AgingStep raises a waiting job's priority by one each time it passes, so
	// that no job waits forever behind more urgent ones. Default 30s.
	AgingStep time.Duration
	// MinSlice is the least time a run gets before ShouldGiveWay says yes.
	// Default 2s.
	MinSlice time.Duration
	// StallAfter marks a running job that reports no progress. Default 10m.
	StallAfter time.Duration
	// Now is the clock. Default time.Now.
	Now func() time.Time
}

func (o Options) withDefaults() (Options, error) {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&o.Linger, 2*time.Minute)
	def(&o.Poll, 200*time.Millisecond)
	def(&o.History, 14*24*time.Hour)
	def(&o.AgingStep, 30*time.Second)
	def(&o.MinSlice, 2*time.Second)
	def(&o.StallAfter, 10*time.Minute)
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.MachineDir == "" {
		o.MachineDir = os.Getenv("WAMMY_JOBS_HOME")
	}
	if o.MachineDir == "" {
		base, err := os.UserConfigDir()
		if err != nil {
			return o, err
		}
		o.MachineDir = filepath.Join(base, "wammy-jobs")
	}
	var err error
	o.MachineDir, err = filepath.Abs(o.MachineDir)
	return o, err
}
