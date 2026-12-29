package coordinator

import (
	"fmt"
	"sort"
	"strings"

	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

var (
	canonicalSectionOrder = []string{"install", "example", "issues"}
	sectionTitles         = map[string]string{
		"install": "安装与依赖",
		"example": "最小运行示例",
		"issues":  "常见问题",
	}
)

// RenderMarkdown renders a GuideRun into the Chinese onboarding guide Markdown
// in canonical section order: install -> example -> issues.
func RenderMarkdown(run GuideRun) string {
	var lines []string
	lines = append(lines,
		"# 开源项目上手指南",
		"",
		fmt.Sprintf("- 仓库：%s", run.RepositoryURL),
		fmt.Sprintf("- 固定提交：`%s`", run.CommitSHA),
		fmt.Sprintf("- 运行 ID：`%s`", run.RunID),
		"",
	)

	ordered := orderResults(run.Results)
	for _, res := range ordered {
		title := sectionTitles[res.SubtaskID]
		if title == "" {
			title = res.SubtaskID
		}
		lines = append(lines,
			fmt.Sprintf("## %s", title),
			"",
			fmt.Sprintf("状态：%s；执行节点：`%s`", res.Status, res.AgentID),
			"",
		)
		for _, finding := range res.Findings {
			lines = append(lines, fmt.Sprintf("- %s", finding.Text))
		}
		if res.Status == contracts.ResultFailed && res.Error != nil && len(res.Findings) == 0 {
			lines = append(lines, fmt.Sprintf("- 任务失败（`%s`）：%s", res.Error.Code, res.Error.Message))
		}
		if len(res.Sources) > 0 {
			lines = append(lines, "", "来源：")
			for _, src := range res.Sources {
				locator := ""
				if src.Locator != nil && *src.Locator != "" {
					locator = fmt.Sprintf("（%s）", *src.Locator)
				}
				lines = append(lines, fmt.Sprintf("- [%s](%s)%s", src.Claim, src.Source, locator))
			}
		}
		lines = append(lines, "")
	}
	return strings.Join(lines, "\n")
}

func orderResults(results []contracts.TaskResult) []contracts.TaskResult {
	byID := make(map[string]contracts.TaskResult, len(results))
	for _, r := range results {
		byID[r.SubtaskID] = r
	}
	ordered := make([]contracts.TaskResult, 0, len(results))
	seen := make(map[string]struct{}, len(results))
	for _, id := range canonicalSectionOrder {
		if r, ok := byID[id]; ok {
			ordered = append(ordered, r)
			seen[id] = struct{}{}
		}
	}
	var extras []string
	for _, r := range results {
		if _, ok := seen[r.SubtaskID]; !ok {
			extras = append(extras, r.SubtaskID)
		}
	}
	sort.Strings(extras)
	for _, id := range extras {
		ordered = append(ordered, byID[id])
	}
	return ordered
}
