package jobs

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// A started worker's standard output and error go to a file of its own,
// <queue>.workers/spawn-<16 hex digits>.log, so that what it prints when it
// dies is not lost. The library never reads these files. The worker removes
// its own when it leaves in good order.

// outputEnv tells a started worker the name of its output file.
const outputEnv = "WAMMY_JOBS_OUTPUT"

func validOutputName(name string) bool {
	id, ok := strings.CutPrefix(name, "spawn-")
	id, ok2 := strings.CutSuffix(id, ".log")
	return ok && ok2 && validWorkerID(id)
}

// workersDir makes the folder for lock and output files. A link in its place
// would put those files, and their removal, somewhere else.
func (q *Queue) workersDir() (string, error) {
	dir := q.path + workersSuffix
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	if fi, err := os.Lstat(dir); err != nil || !fi.IsDir() {
		return "", fmt.Errorf("jobs: %s is not a folder", dir)
	}
	return dir, nil
}

// newOutput creates the output file for a worker about to be started. It
// never opens a file or a link that is already there.
func (q *Queue) newOutput() (*os.File, error) {
	dir, err := q.workersDir()
	if err != nil {
		return nil, err
	}
	q.sweepOutput(dir)
	var b [8]byte
	rand.Read(b[:])
	name := "spawn-" + hex.EncodeToString(b[:]) + ".log"
	return os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o600)
}

// ownOutput is this process's output file, if it was started as a worker of
// this queue and the file is an ordinary one.
func (q *Queue) ownOutput() string {
	name := os.Getenv(outputEnv)
	if !validOutputName(name) {
		return ""
	}
	path := filepath.Join(q.path+workersSuffix, name)
	if fi, err := os.Lstat(path); err != nil || !fi.Mode().IsRegular() {
		return ""
	}
	return path
}

// dropOutput removes this worker's output file, or empties it where a file in
// use cannot be removed; an empty one is cleared away later.
func (q *Queue) dropOutput() {
	if path := q.ownOutput(); path != "" && os.Remove(path) != nil {
		os.Truncate(path, 0)
	}
}

// keptOutputs is how many output files a queue keeps.
const keptOutputs = 20

// sweepOutput removes output files older than History, empty ones that no
// worker can still be starting with, and all but the newest few. It removes
// nothing while a worker of the queue runs: a quiet worker's file is empty and
// old, and what it prints if it dies must have somewhere to go.
func (q *Queue) sweepOutput(dir string) {
	list, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	var files []os.FileInfo
	for _, entry := range list {
		name := entry.Name()
		if id, ok := strings.CutSuffix(name, ".lock"); ok && q.workerAlive(id) {
			return
		}
		if fi, err := entry.Info(); err == nil && validOutputName(name) && fi.Mode().IsRegular() {
			files = append(files, fi)
		}
	}
	slices.SortFunc(files, func(a, b os.FileInfo) int { return b.ModTime().Compare(a.ModTime()) })
	for i, fi := range files {
		age := time.Since(fi.ModTime())
		if i >= keptOutputs || age > q.o.History || (fi.Size() == 0 && age > time.Minute) {
			os.Remove(filepath.Join(dir, fi.Name()))
		}
	}
}

// ownOutputName is the name of this process's output file, or "".
func (q *Queue) ownOutputName() string {
	if path := q.ownOutput(); path != "" {
		return filepath.Base(path)
	}
	return ""
}
