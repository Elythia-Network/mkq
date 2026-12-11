package keys

import (
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

// builderKeysWithArgs are the Builder methods that take an argument,
// with how a job id could name the key they build. Every Builder
// method must be either here or a no-argument method returning a
// queue key, so a key added to Builder later cannot be forgotten. Keys
// that only the Lua scripts build are covered by
// TestCollidesWithQueueKey_CoversEveryLuaKey.
var builderKeysWithArgs = map[string]func(b Builder) (name string, collides bool){
	// A deduplication id with ":" in it names the same key as a
	// three-segment job id.
	"Dedup": func(b Builder) (string, bool) { return strings.TrimPrefix(b.Dedup("user:42"), b.Base()), true },
	// collectMetrics appends ":data" to the metrics key.
	"Metrics": func(b Builder) (string, bool) {
		return strings.TrimPrefix(b.Metrics("completed")+":data", b.Base()), true
	},
	// A scheduler id with ":" in it names the same key as a
	// three-segment job id.
	"Schedule": func(b Builder) (string, bool) { return strings.TrimPrefix(b.Schedule("a:b"), b.Base()), true },
	// The job's own keys.
	"Job":     func(b Builder) (string, bool) { return strings.TrimPrefix(b.Job("x"), b.Base()), false },
	"JobUint": func(b Builder) (string, bool) { return strings.TrimPrefix(b.JobUint(42), b.Base()), false },
	"JobLogs": func(b Builder) (string, bool) { return strings.TrimPrefix(b.JobLogs("x"), b.Base()), false },
	"JobLock": func(b Builder) (string, bool) { return strings.TrimPrefix(b.JobLock("x"), b.Base()), false },
}

func TestCollidesWithQueueKey_CoversEveryBuilderKey(t *testing.T) {
	t.Parallel()
	b := New("bull", "deliver")
	v := reflect.ValueOf(b)
	typ := v.Type()
	noArg := 0
	for i := range typ.NumMethod() {
		m := typ.Method(i)
		if m.Name == "Base" {
			continue
		}
		if f, ok := builderKeysWithArgs[m.Name]; ok {
			name, want := f(b)
			if got := CollidesWithQueueKey(name); got != want {
				t.Errorf("%s: CollidesWithQueueKey(%q) = %v, want %v", m.Name, name, got, want)
			}
			continue
		}
		if m.Type.NumIn() != 1 || m.Type.NumOut() != 1 || m.Type.Out(0).Kind() != reflect.String {
			t.Errorf("%s takes arguments; add it to builderKeysWithArgs", m.Name)
			continue
		}
		noArg++
		key := v.Method(i).Call(nil)[0].String()
		name, ok := strings.CutPrefix(key, b.Base())
		if !ok {
			t.Errorf("%s = %q is not under Base()", m.Name, key)
			continue
		}
		if !CollidesWithQueueKey(name) {
			t.Errorf("%s: a job id %q would name the queue's own key", m.Name, name)
		}
	}
	// 17 は Wait から Repeat までの数。抽出が空振りしても緑にならないよう下限を置く。
	if noArg < 17 {
		t.Fatalf("found %d queue keys without arguments, want at least 17", noArg)
	}
}

func TestCollidesWithQueueKey_LeavesOrdinaryIDs(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"x", "metas", "Meta", "wait-1", "a:repeat:b", "a:de:b", "dedup", "metric", "repeated"} {
		if CollidesWithQueueKey(id) {
			t.Errorf("CollidesWithQueueKey(%q) = true, want false", id)
		}
	}
}

// luaQueueKey matches a queue key a vendored script builds from the
// queue prefix, e.g. `prefix .. "dn:"` or `parentPrefix .. "wait"`.
var luaQueueKey = regexp.MustCompile(`\b\w*[Pp]refix\w*\s*\.\.\s*["']([^"':][^"']*)["']`)

// goQueueKey matches a queue key mkq's Go code builds outside this
// package, e.g. `Base() + "mkq:wake:"`.
var goQueueKey = regexp.MustCompile(`Base\(\)\s*\+\s*"([^"]+)"`)

func TestCollidesWithQueueKey_CoversEveryLuaKey(t *testing.T) {
	t.Parallel()
	names := map[string]bool{}
	err := filepath.WalkDir(filepath.Join("..", "lua", "scripts"), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || filepath.Ext(path) != ".lua" {
			return err
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, m := range luaQueueKey.FindAllSubmatch(src, -1) {
			names[string(m[1])] = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// 抽出が空振りしても緑にならないよう、実在するキーを名指しで要求する。
	for _, want := range []string{"dn:", "de:", "meta", "wait"} {
		if !names[want] {
			t.Fatalf("no script builds prefix .. %q; the pattern no longer matches the scripts (found %v)", want, names)
		}
	}
	for name := range names {
		id := name
		if family, ok := strings.CutSuffix(name, ":"); ok {
			id = family + ":a:b"
		}
		if !CollidesWithQueueKey(id) {
			t.Errorf("the scripts build prefix .. %q, but a job id %q is not reported", name, id)
		}
	}
}

func TestCollidesWithQueueKey_CoversEveryGoKey(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob(filepath.Join("..", "..", "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range goQueueKey.FindAllSubmatch(src, -1) {
			names[string(m[1])] = true
		}
	}
	if !names["mkq:wake:"] {
		t.Fatalf("no Go file builds Base() + %q; the pattern no longer matches (found %v)", "mkq:wake:", names)
	}
	for name := range names {
		id := name
		if family, ok := strings.CutSuffix(name, ":"); ok {
			id = family + ":a"
		}
		if strings.Count(id, ":") == 1 {
			id += ":b"
		}
		if !CollidesWithQueueKey(id) {
			t.Errorf("mkq builds Base() + %q, but a job id %q is not reported", name, id)
		}
	}
}
