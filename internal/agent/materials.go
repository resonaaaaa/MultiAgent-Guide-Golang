package agent

import (
	"path"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/resonaaaaa/multiagent-guide/internal/repository"
)

// SourceDocument is one file or Issue that the LLM is allowed to cite.
type SourceDocument struct {
	SourceID       string
	Title          string
	URL            string
	DefaultLocator string
	Content        string
	Kind           string // "file" or "issue"
	Truncated      bool
}

// MaterialSet holds collected documents and non-fatal collection warnings.
type MaterialSet struct {
	Documents []SourceDocument
	Warnings  []string
}

var textSuffixes = map[string]struct{}{
	".md":       {},
	".markdown": {},
	".rst":      {},
	".txt":      {},
	".py":       {},
	".toml":     {},
	".yaml":     {},
	".yml":      {},
	".json":     {},
	".cfg":      {},
	".ini":      {},
	".sh":       {},
	".bash":     {},
}

var lockNames = map[string]struct{}{
	"package-lock.json": {},
	"yarn.lock":         {},
	"pnpm-lock.yaml":    {},
	"poetry.lock":       {},
	"uv.lock":           {},
	"pipfile.lock":      {},
	"cargo.lock":        {},
}

// TruncateRunes truncates s to at most maxRunes Unicode code points without splitting UTF-8 characters.
func TruncateRunes(s string, maxRunes int) (string, bool) {
	if maxRunes <= 0 {
		return "", len(s) > 0
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s, false
	}
	runes := []rune(s)
	return string(runes[:maxRunes]), true
}

// NormalizePath standardizes path separators and removes leading "./" and "/".
func NormalizePath(p string) string {
	n := strings.ReplaceAll(strings.TrimSpace(p), "\\", "/")
	for strings.HasPrefix(n, "./") {
		n = n[2:]
	}
	return strings.TrimLeft(n, "/")
}

// InScope reports whether p is allowed by material_scope using Python fnmatchcase semantics
// (where '*' matches across '/'). An empty scope allows all paths.
func InScope(p string, scope []string) bool {
	patterns := make([]string, 0, len(scope))
	for _, pat := range scope {
		if strings.TrimSpace(pat) != "" {
			patterns = append(patterns, NormalizePath(pat))
		}
	}
	if len(patterns) == 0 {
		return true
	}
	normalized := NormalizePath(p)
	for _, pattern := range patterns {
		if strings.HasSuffix(pattern, "/") {
			if strings.HasPrefix(normalized, pattern) {
				return true
			}
		} else if fnmatchCase(normalized, pattern) {
			return true
		}
	}
	return false
}

// fnmatchCase implements Python's fnmatch.fnmatchcase: '*' matches any runes including '/',
// '?' matches any single rune, and '[seq]' / '[!seq]' matches character classes.
func fnmatchCase(name, pat string) bool {
	re, err := regexp.Compile(fnmatchToRegexp(pat))
	if err != nil {
		return false
	}
	return re.MatchString(name)
}

func fnmatchToRegexp(pat string) string {
	var b strings.Builder
	b.WriteString("(?s)\\A")
	runes := []rune(pat)
	n := len(runes)
	i := 0
	for i < n {
		c := runes[i]
		i++
		switch c {
		case '*':
			b.WriteString(".*")
		case '?':
			b.WriteByte('.')
		case '[':
			j := i
			if j < n && runes[j] == '!' {
				j++
			}
			if j < n && runes[j] == ']' {
				j++
			}
			for j < n && runes[j] != ']' {
				j++
			}
			if j >= n {
				b.WriteString(`\[`)
			} else {
				stuff := string(runes[i:j])
				stuff = strings.ReplaceAll(stuff, `\`, `\\`)
				b.WriteByte('[')
				if strings.HasPrefix(stuff, "!") {
					b.WriteByte('^')
					stuff = stuff[1:]
				} else if strings.HasPrefix(stuff, "^") {
					b.WriteString(`\^`)
					stuff = stuff[1:]
				}
				b.WriteString(stuff)
				b.WriteByte(']')
				i = j + 1
			}
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("\\z")
	return b.String()
}

func baseNameLower(p string) string {
	return strings.ToLower(path.Base(p))
}

func isRoot(p string) bool {
	return !strings.Contains(p, "/")
}

func isRootReadme(p string) bool {
	return isRoot(p) && strings.HasPrefix(baseNameLower(p), "readme")
}

// IsTextCandidate reports whether p is a non-lock text file eligible for analysis.
func IsTextCandidate(p string) bool {
	name := baseNameLower(p)
	if name == "" || name == "." || name == "/" {
		return false
	}
	if _, isLock := lockNames[name]; isLock || strings.HasSuffix(name, ".lock") {
		return false
	}
	if strings.HasPrefix(name, "readme") {
		return true
	}
	ext := path.Ext(name)
	_, ok := textSuffixes[ext]
	return ok
}

type scoredPath struct {
	score int
	depth int
	size  float64
	path  string
}

func rankAndCut(items []scoredPath, maxFiles int) []string {
	sort.Slice(items, func(i, j int) bool {
		if items[i].score != items[j].score {
			return items[i].score < items[j].score
		}
		if items[i].depth != items[j].depth {
			return items[i].depth < items[j].depth
		}
		if items[i].size != items[j].size {
			return items[i].size < items[j].size
		}
		return items[i].path < items[j].path
	})
	seen := make(map[string]struct{}, maxFiles)
	out := make([]string, 0, maxFiles)
	for _, item := range items {
		if len(out) >= maxFiles {
			break
		}
		if _, dup := seen[item.path]; dup {
			continue
		}
		seen[item.path] = struct{}{}
		out = append(out, item.path)
	}
	return out
}

func sizeFloat(s *int) float64 {
	if s == nil {
		return 1e9
	}
	return float64(*s)
}

// SelectDependencyPaths picks README, dependency manifests, and install docs for Node B.
func SelectDependencyPaths(paths []repository.RepositoryPath, scope []string, maxFiles int) []string {
	var scored []scoredPath
	for _, item := range paths {
		p := item.Path
		if !InScope(p, scope) || !IsTextCandidate(p) {
			continue
		}
		low := strings.ToLower(p)
		name := baseNameLower(p)
		root := isRoot(p)
		score := -1

		switch {
		case root && name == "readme.md":
			score = 0
		case isRootReadme(p):
			score = 1
		case root && name == "pyproject.toml":
			score = 2
		case root && (name == "setup.py" || name == "setup.cfg"):
			score = 3
		case root && strings.HasPrefix(name, "requirements") && (strings.HasSuffix(name, ".txt") || strings.HasSuffix(name, ".in")):
			score = 4
		case root && (name == "pipfile" || name == "environment.yml" || name == "environment.yaml" ||
			strings.HasPrefix(name, "install") || strings.HasPrefix(name, "requirements")):
			score = 5
		case strings.HasPrefix(low, "docs/") && containsAny(low, "install", "setup", "requirement", "dependenc", "getting-started", "getting_started", "quickstart"):
			score = 6
		}
		if score >= 0 {
			scored = append(scored, scoredPath{score: score, size: sizeFloat(item.Size), path: p})
		}
	}
	return rankAndCut(scored, maxFiles)
}

// SelectReadmeExamplePaths picks root README files only (Node B cheap minimal-example path).
func SelectReadmeExamplePaths(paths []repository.RepositoryPath, scope []string, maxFiles int) []string {
	var scored []scoredPath
	for _, item := range paths {
		p := item.Path
		if !InScope(p, scope) || !isRootReadme(p) {
			continue
		}
		priority := 1
		if baseNameLower(p) == "readme.md" {
			priority = 0
		}
		scored = append(scored, scoredPath{score: priority, size: sizeFloat(item.Size), path: p})
	}
	limit := maxFiles
	if limit > 2 {
		limit = 2
	}
	return rankAndCut(scored, limit)
}

// SelectDeepExamplePaths picks README, examples, lightweight docs, and entry points for Node C.
func SelectDeepExamplePaths(paths []repository.RepositoryPath, scope []string, maxFiles int) []string {
	var scored []scoredPath
	for _, item := range paths {
		p := item.Path
		if !InScope(p, scope) || !IsTextCandidate(p) {
			continue
		}
		low := strings.ToLower(p)
		name := baseNameLower(p)
		root := isRoot(p)
		depth := strings.Count(low, "/")
		ext := path.Ext(name)
		score := -1

		switch {
		case root && name == "readme.md":
			score = 0
		case isRootReadme(p):
			score = 1
		case root && name == "pyproject.toml":
			score = 2
		case root && (name == "setup.py" || name == "setup.cfg"):
			score = 3
		case strings.HasPrefix(low, "examples/") || strings.HasPrefix(low, "example/") || strings.HasPrefix(low, "samples/"):
			switch {
			case strings.HasPrefix(name, "readme"):
				score = 2
			case ext == ".py":
				score = 3
			case ext == ".md" || ext == ".rst" || ext == ".txt":
				score = 4
			default:
				score = 5
			}
		case strings.HasPrefix(low, "docs/") && containsAny(low, "quickstart", "quick-start", "getting-started", "getting_started", "usage", "example", "tutorial", "minimal"):
			score = 3
		case name == "__main__.py":
			score = 4
		}
		if score >= 0 {
			scored = append(scored, scoredPath{score: score, depth: depth, size: sizeFloat(item.Size), path: p})
		}
	}
	return rankAndCut(scored, maxFiles)
}

// SelectIssueDocPaths picks README, FAQ, troubleshooting, and contributing docs for Node D.
func SelectIssueDocPaths(paths []repository.RepositoryPath, scope []string, maxFiles int) []string {
	var scored []scoredPath
	for _, item := range paths {
		p := item.Path
		if !InScope(p, scope) || !IsTextCandidate(p) {
			continue
		}
		low := strings.ToLower(p)
		name := baseNameLower(p)
		root := isRoot(p)
		score := -1

		switch {
		case root && name == "readme.md":
			score = 0
		case isRootReadme(p) || (root && hasAnyPrefix(name,
			"faq", "troubleshoot", "known-issues", "known_issues",
			"common-issues", "common_issues", "common-errors", "common_errors", "support",
		)):
			score = 1
		case strings.HasPrefix(low, "docs/") && containsAny(name,
			"faq", "troubleshoot", "common", "error", "problem", "known-issue", "known_issue", "debug",
		):
			score = 2
		case root && strings.HasPrefix(name, "contributing"):
			score = 4
		}
		if score >= 0 {
			scored = append(scored, scoredPath{score: score, size: sizeFloat(item.Size), path: p})
		}
	}
	return rankAndCut(scored, maxFiles)
}

var issueTerms = []string{
	"error",
	"exception",
	"traceback",
	"fail",
	"failure",
	"crash",
	"bug",
	"cannot",
	"can't",
	"doesn't work",
	"not work",
	"unable",
	"broken",
	"install",
	"import",
	"modulenotfounderror",
	"importerror",
	"version",
	"unsupported",
	"problem",
}

// RankIssues selects up to maxIssues problem-like Issues while preserving original API order on ties.
func RankIssues(issues []repository.RepositoryIssue, maxIssues int) []repository.RepositoryIssue {
	if maxIssues <= 0 || len(issues) == 0 {
		return []repository.RepositoryIssue{}
	}
	type rankedIssue struct {
		negScore int
		index    int
		issue    repository.RepositoryIssue
	}
	scored := make([]rankedIssue, len(issues))
	for i, issue := range issues {
		text := strings.ToLower(issue.Title + "\n" + issue.Body)
		hits := 0
		for _, term := range issueTerms {
			if strings.Contains(text, term) {
				hits++
			}
		}
		labelBonus := 0
		for _, label := range issue.Labels {
			switch strings.ToLower(label) {
			case "bug", "question", "documentation":
				labelBonus = 2
			}
		}
		openBonus := 0
		if strings.ToLower(issue.State) == "open" {
			openBonus = 1
		}
		score := hits*3 + labelBonus + openBonus
		scored[i] = rankedIssue{negScore: -score, index: i, issue: issue}
	}
	sort.Slice(scored, func(i, j int) bool {
		if scored[i].negScore != scored[j].negScore {
			return scored[i].negScore < scored[j].negScore
		}
		return scored[i].index < scored[j].index
	})
	if maxIssues > len(scored) {
		maxIssues = len(scored)
	}
	out := make([]repository.RepositoryIssue, maxIssues)
	for i := 0; i < maxIssues; i++ {
		out[i] = scored[i].issue
	}
	return out
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

func hasAnyPrefix(s string, prefixes ...string) bool {
	for _, pre := range prefixes {
		if strings.HasPrefix(s, pre) {
			return true
		}
	}
	return false
}
