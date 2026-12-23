package jobs_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	jobs "github.com/wamra/wammy-jobs"
)

type thumb struct{ File string }

// The quick start in one process: Spawn is empty, so the program calls Work
// itself.
func Example() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "thumbs")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	q, err := jobs.Open(filepath.Join(dir, "jobs.db"), jobs.Options{
		Owner:      "thumbs",
		MachineDir: dir,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer q.Close()

	jobs.Handle(q, "thumb", func(ctx context.Context, r *jobs.Run[thumb]) error {
		fmt.Println("making a thumbnail of", r.Args.File)
		return nil
	}, jobs.Kind{})

	for range 2 {
		_, merged, err := q.Add(ctx, "thumb", thumb{"cat.png"}, jobs.Key("cat.png"))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("merged:", merged)
	}

	if err := q.Work(ctx, jobs.WorkOptions{}); err != nil {
		log.Fatal(err)
	}

	// Output:
	// merged: false
	// merged: true
	// making a thumbnail of cat.png
}
