package jobs

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ncruces/go-sqlite3/driver"
)

// openDB opens or creates an owner-only SQLite database and brings it to the
// given schema. Several processes may create the same file at once.
func openDB(path string, migrations []string) (*sql.DB, error) {
	return openDBWith(path, migrations, 30000, 500)
}

// openDBWith is openDB with a chosen wait: busyMS for a lock inside SQLite,
// and tries for the moments SQLite does not wait at all.
func openDBWith(path string, migrations []string, busyMS, tries int) (*sql.DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	// SQLite gives its -wal and -shm files the mode of the database file.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	f.Close()

	q := url.Values{}
	q.Add("_txlock", "immediate")
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", busyMS))
	q.Add("_pragma", "journal_mode(wal)")
	q.Add("_pragma", "synchronous(normal)")
	dsn := "file:" + (&url.URL{Path: path}).EscapedPath() + "?" + q.Encode()

	var db *sql.DB
	// Switching a new database to WAL does not wait for busy_timeout.
	for i := 0; ; i++ {
		if db, err = driver.Open(dsn); err == nil {
			db.SetMaxOpenConns(1)
			if err = migrate(db, migrations); err == nil {
				return db, nil
			}
			db.Close()
		}
		msg := err.Error()
		if i >= tries || !(strings.Contains(msg, "locked") || strings.Contains(msg, "busy")) {
			return nil, fmt.Errorf("jobs: open %s: %w", path, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// migrate creates the tables. Later releases only add tables and columns, so an
// older release can still use a newer database; one that cannot says so in the
// min_reader setting.
//
// migrations[i] takes a database from version i to i+1. Never change one that
// has been released: add another.
func migrate(db *sql.DB, migrations []string) error {
	version := len(migrations)
	var have int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&have); err != nil {
		return err
	}
	if have > version {
		var need int
		err := db.QueryRow(`SELECT CAST(value AS INTEGER) FROM settings WHERE name='min_reader'`).Scan(&need)
		if err == nil && need > version {
			return ErrNewerSchema
		}
		return nil
	}
	if have == version {
		return nil
	}
	return write(context.Background(), db, func(tx *sql.Tx) error {
		// Another process may have migrated since the version was read.
		var now int
		if err := tx.QueryRow(`PRAGMA user_version`).Scan(&now); err != nil || now >= version {
			return err
		}
		for _, step := range migrations[now:] {
			if _, err := tx.Exec(step); err != nil {
				return err
			}
		}
		_, err := tx.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, version))
		return err
	})
}

// write runs fn in one write transaction.
func write(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

var (
	queueMigrations   = []string{queueSchema, eventsSchema}
	machineMigrations = []string{machineSchema}
)

const queueSchema = `
CREATE TABLE IF NOT EXISTS jobs (
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  kind           TEXT NOT NULL,
  key            TEXT NOT NULL DEFAULT '',
  args           TEXT NOT NULL DEFAULT 'null',
  priority       INTEGER NOT NULL DEFAULT 0,
  state          TEXT NOT NULL,
  run_at         INTEGER NOT NULL DEFAULT 0,
  not_before     INTEGER NOT NULL DEFAULT 0,
  queued_since   INTEGER NOT NULL DEFAULT 0,
  created        INTEGER NOT NULL DEFAULT 0,
  finished       INTEGER NOT NULL DEFAULT 0,
  run_no         INTEGER NOT NULL DEFAULT 0,
  attempts       INTEGER NOT NULL DEFAULT 0,
  max_attempts   INTEGER NOT NULL DEFAULT 5,
  checkpoint     TEXT,
  progress_done  INTEGER NOT NULL DEFAULT 0,
  progress_total INTEGER NOT NULL DEFAULT 0,
  progress_at    INTEGER NOT NULL DEFAULT 0,
  cancel         INTEGER NOT NULL DEFAULT 0,
  worker         TEXT NOT NULL DEFAULT '',
  trigger        TEXT NOT NULL DEFAULT '',
  last_error     TEXT NOT NULL DEFAULT ''
);
-- One queued job per merge key. A running one does not block a new one, so a
-- trigger during a run queues exactly one more run.
CREATE UNIQUE INDEX IF NOT EXISTS jobs_one_queued ON jobs(kind, key) WHERE state = 'queued' AND key <> '';
CREATE INDEX IF NOT EXISTS jobs_state ON jobs(state, kind, key);
CREATE TABLE IF NOT EXISTS runs (
  id       INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id   INTEGER NOT NULL,
  number   INTEGER NOT NULL,
  trigger  TEXT NOT NULL DEFAULT '',
  started  INTEGER NOT NULL,
  finished INTEGER NOT NULL DEFAULT 0,
  outcome  TEXT NOT NULL,
  error    TEXT NOT NULL DEFAULT '',
  log      TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS runs_job ON runs(job_id);
CREATE TABLE IF NOT EXISTS workers (
  id       TEXT PRIMARY KEY,
  pid      INTEGER NOT NULL,
  lockfile TEXT NOT NULL,
  kinds    TEXT NOT NULL,
  started  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS settings (name TEXT PRIMARY KEY, value TEXT NOT NULL);
`

const machineSchema = `
CREATE TABLE IF NOT EXISTS queues (path TEXT PRIMARY KEY, owner TEXT NOT NULL DEFAULT '', seen INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS limits (
  name       TEXT PRIMARY KEY,
  concurrent INTEGER NOT NULL DEFAULT 1,
  every_ms   INTEGER NOT NULL DEFAULT 0,
  next_at    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS holders (name TEXT NOT NULL, holder TEXT NOT NULL, lockfile TEXT NOT NULL, since INTEGER NOT NULL, PRIMARY KEY (name, holder));
CREATE TABLE IF NOT EXISTS waiting (name TEXT NOT NULL, holder TEXT NOT NULL, lockfile TEXT NOT NULL, priority INTEGER NOT NULL, since INTEGER NOT NULL, PRIMARY KEY (name, holder));
CREATE TABLE IF NOT EXISTS settings (name TEXT PRIMARY KEY, value TEXT NOT NULL);
`
