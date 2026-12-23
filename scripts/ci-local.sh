#!/usr/bin/env bash
# Runs the jobs of .github/workflows/ci.yml on this Mac, with no GitHub Actions:
#   mac          gofmt, go vet, go test, go test -race, native               (macos-latest)
#   linux-arm64  the same in Docker, native arm64                            (ubuntu-24.04-arm)
#   linux-amd64  the same in Docker, amd64 under emulation                   (ubuntu-latest)
#   windows      the .winci.yml steps on the local ARM Windows VM, arm64 Go  (windows-11-arm)
#   windows-x64  the same steps with x64 Go under emulation                  (windows-latest). Not in the default set:
#                on the ARM VM a killed emulated process sometimes never exits, so run it when x64 parity matters.
# The Windows jobs run no race detector: the VM has no C compiler.
# Usage: scripts/ci-local.sh [JOB...]   default: every job but windows-x64. Exit 0 only when every job passed.
# Tests run against the working tree (uncommitted changes included). Logs: .git/ci-local/<job>.log.
# Native jobs run under a throwaway HOME so nothing touches the real ~/.config.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
NAME="$(basename "$(git remote get-url origin 2>/dev/null || echo "$ROOT")" .git)"
GOVER="$(sed -n 's/^go \([0-9.]*\)$/\1/p' go.mod)"
IMAGE="golang:${GOVER}-trixie"
WINCI="${WINCI:-$HOME/.local/bin/winci}"
LOGS="$(git rev-parse --absolute-git-dir)/ci-local"
ALL=(mac linux-arm64 linux-amd64 windows)   # plus windows-x64 on request
JOBS=("$@"); [ ${#JOBS[@]} -gt 0 ] || JOBS=("${ALL[@]}")
mkdir -p "$LOGS"

# A throwaway HOME that keeps the real Go caches, so native jobs reuse downloaded modules.
TMPROOT="$(mktemp -d)"; trap 'chmod -R u+w "$TMPROOT" 2>/dev/null; rm -rf "$TMPROOT"' EXIT
GOENV_KEEP=(GOMODCACHE="$(go env GOMODCACHE)" GOCACHE="$(go env GOCACHE)" GOPATH="$(go env GOPATH)")
isolated() { mkdir -p "$TMPROOT/home"; env HOME="$TMPROOT/home" USERPROFILE="$TMPROOT/home" XDG_CONFIG_HOME="$TMPROOT/home/.config" "${GOENV_KEEP[@]}" "$@"; }

# The working tree (tracked and untracked, minus ignored files) as a tar stream.
tree_tar() { git ls-files -z -co --exclude-standard | while IFS= read -r -d '' f; do [ -e "$f" ] && printf '%s\0' "$f"; done | COPYFILE_DISABLE=1 tar --null -T - -cf -; }  # no macOS ._ files

# The checks of the native and Linux jobs, as one shell line so both run the same.
CHECKS='fmt="$(gofmt -l .)" && { [ -z "$fmt" ] || { echo "gofmt needed: $fmt"; false; }; } && go vet ./... && go test -count=1 ./... && go test -race -count=1 ./...'

job_mac() { isolated bash -c "$CHECKS"; }

linux() {
  # Docker Desktop's DNS sometimes fails a lookup: retry, then fall back to a local copy of the image.
  local i; for i in 1 2 3; do docker pull -q --platform "linux/$1" "$IMAGE" >/dev/null && break; sleep 5; done
  docker image inspect "$IMAGE" >/dev/null || return 1
  # Tests run as a non-root user, as on GitHub's runners: root ignores file permissions,
  # so tests of unreadable files and directories would fail.
  tree_tar | docker run --rm -i --platform "linux/$1" -e GOTOOLCHAIN=local -e CHECKS="$CHECKS" \
    -v ci-local-gomod-ci:/home/ci/go/pkg/mod -v "ci-local-gocache-ci-$1:/home/ci/.cache/go-build" "$IMAGE" \
    bash -c 'useradd -M -d /home/ci ci && chown ci:ci /home/ci /home/ci/go /home/ci/go/pkg /home/ci/go/pkg/mod /home/ci/.cache /home/ci/.cache/go-build &&
      mkdir /w && cd /w && tar -xf - && chown -R ci:ci /w &&
      su ci -s /bin/bash -c "export PATH=/usr/local/go/bin:\$PATH HOME=/home/ci GOPATH=/home/ci/go GOTOOLCHAIN=local; eval \"\$CHECKS\""'
}
job_linux-arm64() { linux arm64; }
job_linux-amd64() { linux amd64; }

# winci fills its own module cache on this Mac: offer it the modules already downloaded here first, so it
# needs the network only for one that is missing. go.sum still verifies every module.
winci_run() { GOPROXY="file://$(go env GOMODCACHE)/cache/download,$(go env GOPROXY)" "$WINCI" run --repo "$ROOT"; }
job_windows() { winci_run; }
job_windows-x64() { WINCI_GO_ARCH=amd64 winci_run; }

declare -a RESULTS=(); failed=0
for j in "${JOBS[@]}"; do
  declare -F "job_$j" >/dev/null || { echo "unknown job: $j (jobs: ${ALL[*]} windows-x64)" >&2; exit 2; }
  start=$SECONDS
  printf '== %s ... ' "$j"
  if "job_$j" >"$LOGS/$j.log" 2>&1; then s=PASS; else s=FAIL; failed=1; fi
  echo "$s ($((SECONDS - start))s, log $LOGS/$j.log)"
  RESULTS+=("$(printf '%-12s %s %5ss' "$j" "$s" "$((SECONDS - start))")")
done
echo; echo "ci-local $NAME @ $(git rev-parse --short HEAD)$([ -z "$(git status --porcelain)" ] || echo ' +uncommitted')"
printf '  %s\n' "${RESULTS[@]}"
exit $failed
