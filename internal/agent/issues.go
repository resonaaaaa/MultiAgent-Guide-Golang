package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/resonaaaaa/multiagent-guide/internal/repository"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// CommonIssuesStrategy implements Node D's FAQ/troubleshooting + public Issues synthesis.
type CommonIssuesStrategy struct{}

func (CommonIssuesStrategy) TaskTypes() []contracts.TaskType {
	return []contracts.TaskType{contracts.TaskCommonIssues}
}

func (CommonIssuesStrategy) Collect(ctx context.Context, assign contracts.TaskAssignment, repo repository.Reader, p *Pipeline) (MaterialSet, error) {
	var warnings []string
	var docs []SourceDocument
	budget := p.config.GitHub.MaxTotalChars
	used := 0

	paths, err := repo.ListPaths(ctx)
	if err != nil {
		code := "REPOSITORY_ERROR"
		var repoErr *repository.Error
		if errors.As(err, &repoErr) {
			code = repoErr.Code
		}
		warnings = append(warnings, fmt.Sprintf("repository tree unavailable: %s", code))
	} else if len(paths) > 0 {
		if repo.TreeTruncated() {
			warnings = append(warnings, "GitHub tree response was truncated")
		}
		selected := SelectIssueDocPaths(paths, assign.MaterialScope, p.config.GitHub.MaxFiles)
		docs = p.ReadFiles(ctx, repo, selected, &warnings)
		for _, doc := range docs {
			used += utf8.RuneCountInString(doc.Content)
		}
	}

	issueLimit := p.config.GitHub.MaxIssues
	var issues []repository.RepositoryIssue
	if issueLimit > 0 {
		fetchLimit := issueLimit * 4
		if fetchLimit < 10 {
			fetchLimit = 10
		}
		fetchedIssues, err := repo.ListIssues(ctx, fetchLimit)
		if err != nil {
			code := "REPOSITORY_ERROR"
			var repoErr *repository.Error
			if errors.As(err, &repoErr) {
				code = repoErr.Code
			}
			warnings = append(warnings, fmt.Sprintf("GitHub Issues unavailable: %s", code))
		} else {
			issues = fetchedIssues
		}
	}

	for idx, issue := range RankIssues(issues, issueLimit) {
		remaining := budget - used
		if remaining <= 0 {
			warnings = append(warnings, "total material budget reached before all Issues")
			break
		}
		labelsStr := "(none)"
		if len(issue.Labels) > 0 {
			labelsStr = strings.Join(issue.Labels, ", ")
		}
		body := strings.TrimSpace(issue.Body)
		if body == "" {
			body = "(no body)"
		}
		issueText := fmt.Sprintf("Issue #%d: %s\nState: %s\nLabels: %s\n\n%s",
			issue.Number, issue.Title, issue.State, labelsStr, body)
		truncated := false
		if issueText, truncated = TruncateRunes(issueText, remaining); truncated {
			warnings = append(warnings, fmt.Sprintf("Issue #%d: truncated by material budget", issue.Number))
		}
		docs = append(docs, SourceDocument{
			SourceID:       fmt.Sprintf("I%d", idx+1),
			Title:          fmt.Sprintf("Issue #%d: %s", issue.Number, issue.Title),
			URL:            issue.URL,
			DefaultLocator: fmt.Sprintf("Issue #%d", issue.Number),
			Content:        issueText,
			Kind:           "issue",
			Truncated:      truncated,
		})
		used += utf8.RuneCountInString(issueText)
	}

	if len(docs) == 0 {
		warnings = append(warnings, "no FAQ, troubleshooting document, or Issue available")
	}
	return MaterialSet{Documents: docs, Warnings: warnings}, nil
}

func (CommonIssuesStrategy) RoleInstructions() string {
	return `你的角色是节点 D：常见问题专家。资料包括 README/FAQ/故障排查文档，以及少量公开 GitHub Issues。
请提取“常见问题”所需事实，优先选择对首次使用者最有代表性的 2 到 6 个问题：
1. 每条尽量说明：错误现象、适用条件/触发环境、资料给出的处理办法。
2. FAQ/项目文档与用户 Issue 必须区分：Issue 是用户报告，不一定经过维护者确认；应写“有用户报告……”而不要写成官方结论。
3. 如果问题没有给出确认的解决办法，明确写“该 Issue 未给出确认的解决办法”或“文档未说明解决办法”，不要猜。
4. 每个问题尽量给出对应资料引用；有错误原文、命令或版本条件时优先保留原文。
输出 2 到 6 条中文 findings，每条聚焦一个错误现象，不要编造不存在的 FAQ 或 Issue。`
}
