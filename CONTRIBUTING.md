# Contributing

## Build and test

Go 1.26 is needed; no C compiler for the build and tests.

```sh
gofmt -l .
go vet ./...
go test -count=1 ./...
```

The tests need no network once the modules are downloaded. Some start copies of
the test binary as separate processes and kill them.

`scripts/ci-local.sh` runs the whole gate: the checks above on macOS and on
Linux in Docker, with the race detector (which does need a C compiler), and the
tests on a local Windows VM. Name the jobs to run only some of them, for
example `scripts/ci-local.sh mac`.

## Pull requests

- Keep a change small and focused, with a test for new behavior.
- A job runs at least once and a finished result is never lost. Keep the tests
  in `guarantees_test.go` passing.
- Programs built with different releases share the database files. Schema
  changes only add tables and columns.
- A change to the public API or to documented behavior updates `README.md`.
- Commit messages: a plain imperative summary line.
- No attribution trailers or sign-off lines are required, and there is no DCO or
  CLA. By contributing you agree that your work is released under the MIT
  license in `LICENSE`.
