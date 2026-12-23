// Package jobs is a durable job queue for programs on one machine, kept in
// SQLite. There is no service to install: whoever adds a job makes sure a
// worker is running, the worker drains the queue and exits.
//
// A job runs at least once. A worker that dies leaves its job to be run again,
// so a handler must be safe to run twice.
package jobs
