package jobs

import (
	"os"
	"path/filepath"
	"testing"
)

func mustNotExist(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); err == nil {
		t.Fatalf("%s was created", path)
	}
}

// A workers row cannot name a file for a worker to delete, lock or create.
func TestWorkerRowCannotNameAFile(t *testing.T) {
	e := newEnv(t)
	q := e.open(func(o *Options) { o.Spawn = helperCmd("work", e.dir, e.path).Args })
	registerDefault(q)
	victim := filepath.Join(e.dir, "victim.txt")
	if err := os.WriteFile(victim, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	absent := filepath.Join(e.dir, "absent.txt")
	rows := map[string]string{
		"00000000000000aa": victim,          // a well-formed id with a path of its own
		"00000000000000bb": absent,          // a path that does not exist
		"../../victim.txt": victim,          // an id that climbs out of the folder
		"../absent":        absent,          //
		"":                 victim,          // no id
		"00000000000000AA": "/dev/null",     // upper case is never written
		"00000000000000cc": e.dir,           // a folder
		"0123":             "relative/path", //
	}
	for id, path := range rows {
		if _, err := q.db.Exec(`INSERT INTO workers(id, pid, lockfile, kinds, started) VALUES(?, 1, ?, '["task","model"]', 0)`, id, path); err != nil {
			t.Fatal(err)
		}
	}
	// Add probes the rows to decide whether to start a worker; the worker
	// then clears them.
	id := add(t, q, "task", e.task("a", 0))
	eventually(t, "the job to finish", func() bool { return get(t, q, id).State == Done })
	eventually(t, "the planted rows to go", func() bool {
		var n int
		return q.db.QueryRow(`SELECT count(*) FROM workers WHERE pid=1`).Scan(&n) == nil && n == 0
	})
	if b, err := os.ReadFile(victim); err != nil || string(b) != "keep" {
		t.Fatalf("victim: %q %v", b, err)
	}
	mustNotExist(t, absent)
	mustNotExist(t, filepath.Join(e.dir, "relative"))
	left, _ := os.ReadDir(q.path + ".workers")
	for _, f := range left {
		if len(f.Name()) != len("0123456789abcdef.lock") && !validOutputName(f.Name()) {
			t.Fatalf("unexpected file %s in the workers folder", f.Name())
		}
	}
}

// The shared file cannot make a program create, lock or read a file either.
func TestMachineRowCannotNameAFile(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	registerDefault(q)
	victim := filepath.Join(e.dir, "victim.txt")
	os.WriteFile(victim, []byte("keep"), 0o600)
	absent := filepath.Join(e.dir, "absent.txt")
	missing := filepath.Join(e.dir, "x.db.workers", "00000000000000aa.lock")
	mdb, err := q.m.open()
	if err != nil {
		t.Fatal(err)
	}
	for i, path := range []string{victim, absent, missing, "relative.workers/00000000000000aa.lock", e.dir} {
		for _, table := range []string{"holders", "waiting"} {
			extra, value := "", ""
			if table == "waiting" {
				extra, value = ", priority", ", 1000"
			}
			if _, err := mdb.Exec(`INSERT INTO `+table+`(name, holder, lockfile, since`+extra+`) VALUES('model', ?, ?, 0`+value+`)`, i, path); err != nil {
				t.Fatal(err)
			}
		}
	}
	// A limit of one with five planted holders: the job runs only if every
	// planted row is judged dead.
	jid := add(t, q, "model", e.task("a", 0))
	work(t, q)
	if j := get(t, q, jid); j.State != Done {
		t.Fatal(j.State)
	}
	if b, err := os.ReadFile(victim); err != nil || string(b) != "keep" {
		t.Fatalf("victim: %q %v", b, err)
	}
	mustNotExist(t, absent)
	mustNotExist(t, filepath.Dir(missing))
	mustNotExist(t, "relative.workers")
}

// A workers folder that is a link elsewhere is refused.
func TestWorkersFolderMustNotBeALink(t *testing.T) {
	e := newEnv(t)
	q := e.open()
	registerDefault(q)
	elsewhere := filepath.Join(e.dir, "elsewhere")
	os.Mkdir(elsewhere, 0o700)
	if err := os.Symlink(elsewhere, q.path+".workers"); err != nil {
		t.Skip("no symlinks here:", err)
	}
	add(t, q, "task", e.task("a", 0))
	if err := q.Work(ctx, WorkOptions{}); err == nil {
		t.Fatal("worked through a linked workers folder")
	}
	if left, _ := os.ReadDir(elsewhere); len(left) != 0 {
		t.Fatalf("wrote %d files through the link", len(left))
	}
}
