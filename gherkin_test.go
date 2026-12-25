package jobs

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The feature files under features/ describe the library's behaviour. Each
// scenario carries its own id and names the test that proves it, or is marked
// @pending when the behaviour is wanted and not built. This test keeps those
// tags true: ids unique and without gaps, every named test present.
func TestFeatureFilesNameRealTests(t *testing.T) {
	sources, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	more, err := filepath.Glob(filepath.Join("internal", "*", "*_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	declared := regexp.MustCompile(`(?m)^func ((?:Test|Example)\w*)\(`)
	tests := map[string]bool{}
	for _, path := range append(sources, more...) {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range declared.FindAllSubmatch(text, -1) {
			tests[string(m[1])] = true
		}
	}

	files, err := filepath.Glob(filepath.Join("features", "*.feature"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no feature files found")
	}
	idShape := regexp.MustCompile(`^@id:SCN-(\d{3})$`)
	seen := map[string]string{}
	scenarios := 0
	for _, path := range files {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var tags []string
		for n, line := range strings.Split(string(text), "\n") {
			line = strings.TrimSpace(line)
			where := path + ":" + itoa(n+1)
			switch {
			case strings.HasPrefix(line, "@"):
				tags = append(tags, strings.Fields(line)...)
			case strings.HasPrefix(line, "Scenario:"), strings.HasPrefix(line, "Scenario Outline:"):
				scenarios++
				var ids, named []string
				pending := false
				for _, tag := range tags {
					switch {
					case strings.HasPrefix(tag, "@id:"):
						ids = append(ids, tag)
					case strings.HasPrefix(tag, "@test:"):
						named = append(named, strings.TrimPrefix(tag, "@test:"))
					case tag == "@pending":
						pending = true
					}
				}
				if len(ids) != 1 || !idShape.MatchString(ids[0]) {
					t.Errorf("%s: a scenario needs exactly one @id:SCN-NNN tag, got %v", where, ids)
				} else if first, dup := seen[ids[0]]; dup {
					t.Errorf("%s: %s is already used at %s", where, ids[0], first)
				} else {
					seen[ids[0]] = where
				}
				switch {
				case pending && len(named) > 0:
					t.Errorf("%s: a @pending scenario must not name a test", where)
				case !pending && len(named) == 0:
					t.Errorf("%s: the scenario names no test and is not @pending", where)
				}
				for _, name := range named {
					if !tests[name] {
						t.Errorf("%s: @test:%s is not a test in this module", where, name)
					}
				}
				tags = nil
			case line == "" || strings.HasPrefix(line, "#"):
			default:
				tags = nil
			}
		}
	}
	for n := 1; n <= scenarios; n++ {
		id := "@id:SCN-" + pad3(n)
		if _, ok := seen[id]; !ok {
			t.Errorf("%s is missing: ids run from 001 to %s without gaps", id, pad3(scenarios))
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits []byte
	for ; n > 0; n /= 10 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
	}
	return string(digits)
}

func pad3(n int) string {
	s := itoa(n)
	for len(s) < 3 {
		s = "0" + s
	}
	return s
}
