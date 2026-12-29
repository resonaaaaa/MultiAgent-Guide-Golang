package agent

import (
	"reflect"
	"slices"
	"testing"

	"github.com/resonaaaaa/multiagent-guide/internal/repository"
)

func rp(p string, size int) repository.RepositoryPath {
	return repository.RepositoryPath{Path: p, Size: &size}
}

var samplePaths = []repository.RepositoryPath{
	rp("README.md", 500),
	rp("README.rst", 200),
	rp("pyproject.toml", 300),
	rp("requirements.txt", 100),
	rp("setup.py", 80),
	rp("docs/installation.md", 400),
	rp("docs/quickstart.md", 350),
	rp("docs/api.md", 3000),
	rp("docs/troubleshooting.md", 600),
	rp("docs/faq.md", 500),
	rp("FAQ.md", 450),
	rp("CONTRIBUTING.md", 700),
	rp("examples/README.md", 250),
	rp("examples/minimal.py", 300),
	rp("examples/config.yaml", 60),
	rp("examples/image.png", 2000),
	rp("src/demo/__main__.py", 90),
	rp("uv.lock", 50000),
	rp("LICENSE", 1000),
}

func TestInScopeMatchesFnmatchCaseAcrossSlashes(t *testing.T) {
	if !InScope("README.md", nil) {
		t.Fatal("empty scope should allow all")
	}
	if !InScope("examples/a.py", []string{"examples/**"}) {
		t.Fatal("examples/** should match examples/a.py")
	}
	if !InScope("examples/nested/deep/a.py", []string{"examples/*"}) {
		t.Fatal("fnmatchcase * should match across /")
	}
	if !InScope("docs/install.md", []string{"docs/"}) {
		t.Fatal("trailing slash should match directory prefix")
	}
	if InScope("examples/a.py", []string{"README.md", "docs/**"}) {
		t.Fatal("examples/a.py should not match README.md or docs/**")
	}
	if !InScope("README.md", []string{"./README.md"}) {
		t.Fatal("./README.md should normalize and match")
	}
}

func TestMaterialSelectionsMatchPythonSemantics(t *testing.T) {
	dep := SelectDependencyPaths(samplePaths, nil, 8)
	wantPrefix := []string{"README.md", "README.rst", "pyproject.toml", "setup.py"}
	if !reflect.DeepEqual(dep[:4], wantPrefix) {
		t.Fatalf("dependency prefix got %v, want %v", dep[:4], wantPrefix)
	}
	if !slices.Contains(dep, "requirements.txt") || !slices.Contains(dep, "docs/installation.md") {
		t.Fatalf("missing expected dependency docs in %v", dep)
	}
	if slices.Contains(dep, "uv.lock") || slices.Contains(dep, "docs/api.md") {
		t.Fatalf("unexpected file in dependency selection: %v", dep)
	}

	scopedDep := SelectDependencyPaths(samplePaths, []string{"README.md", "pyproject.toml", "examples/**"}, 8)
	if !reflect.DeepEqual(scopedDep, []string{"README.md", "pyproject.toml"}) {
		t.Fatalf("scoped dep got %v", scopedDep)
	}

	cheap := SelectReadmeExamplePaths(samplePaths, nil, 8)
	if !reflect.DeepEqual(cheap, []string{"README.md", "README.rst"}) {
		t.Fatalf("cheap example got %v", cheap)
	}

	deep := SelectDeepExamplePaths(samplePaths, nil, 10)
	if !reflect.DeepEqual(deep[:3], []string{"README.md", "README.rst", "pyproject.toml"}) {
		t.Fatalf("deep example prefix got %v", deep[:3])
	}
	for _, want := range []string{"examples/README.md", "examples/minimal.py", "examples/config.yaml", "docs/quickstart.md", "src/demo/__main__.py"} {
		if !slices.Contains(deep, want) {
			t.Fatalf("deep example missing %s: %v", want, deep)
		}
	}
	if slices.Contains(deep, "examples/image.png") || slices.Contains(deep, "docs/api.md") {
		t.Fatalf("deep example included non-candidate: %v", deep)
	}

	issueDocs := SelectIssueDocPaths(samplePaths, nil, 6)
	for _, want := range []string{"README.md", "FAQ.md", "docs/faq.md", "docs/troubleshooting.md"} {
		if !slices.Contains(issueDocs, want) {
			t.Fatalf("issue docs missing %s: %v", want, issueDocs)
		}
	}
}

func TestRankIssuesAndTruncateRunes(t *testing.T) {
	issues := []repository.RepositoryIssue{
		{Number: 1, Title: "Feature request", Body: "Add something", URL: "https://x/1", State: "open", Labels: []string{"enhancement"}},
		{Number: 2, Title: "ImportError when installing", Body: "Traceback ...", URL: "https://x/2", State: "open", Labels: []string{"bug"}},
		{Number: 3, Title: "Crash on startup", Body: "It crashes", URL: "https://x/3", State: "closed"},
	}
	ranked := RankIssues(issues, 2)
	if len(ranked) != 2 || ranked[0].Number != 2 || ranked[1].Number != 3 {
		t.Fatalf("unexpected ranked issues: %+v", ranked)
	}
	if len(RankIssues(issues, 0)) != 0 {
		t.Fatal("expected empty slice for maxIssues=0")
	}

	// Ensure Chinese runes are never split mid-character.
	s, cut := TruncateRunes("中文测试字符串", 3)
	if !cut || s != "中文测" {
		t.Fatalf("TruncateRunes got (%q, %v)", s, cut)
	}
}
