package agent

import (
	"context"

	"github.com/resonaaaaa/multiagent-guide/internal/repository"
	"github.com/resonaaaaa/multiagent-guide/pkg/contracts"
)

// DependencyStrategy implements Node B's installation & dependencies extraction.
type DependencyStrategy struct{}

func (DependencyStrategy) TaskTypes() []contracts.TaskType {
	return []contracts.TaskType{contracts.TaskInstallDependencies}
}

func (DependencyStrategy) Collect(ctx context.Context, assign contracts.TaskAssignment, repo repository.Reader, p *Pipeline) (MaterialSet, error) {
	var warnings []string
	paths, err := repo.ListPaths(ctx)
	if err != nil {
		return MaterialSet{}, err
	}
	if repo.TreeTruncated() {
		warnings = append(warnings, "GitHub tree response was truncated")
	}
	selected := SelectDependencyPaths(paths, assign.MaterialScope, p.config.GitHub.MaxFiles)
	docs := p.ReadFiles(ctx, repo, selected, &warnings)
	if len(docs) == 0 {
		warnings = append(warnings, "no dependency or installation document matched")
	}
	return MaterialSet{Documents: docs, Warnings: warnings}, nil
}

func (DependencyStrategy) RoleInstructions() string {
	return `你的角色是节点 B：安装与依赖专家。请从资料中提取“环境要求”和“安装步骤”所需事实。
需要覆盖（有则写，没有就明确写“仓库文档未说明”）：
1. Python 版本要求（例如 requires-python；只能引用资料原文，不要自行推断）。
2. 依赖声明：项目依赖清单或主要依赖；如果有可选依赖/开发依赖，可简要区分。
3. 文档给出的安装命令：必须逐字保留命令和关键参数，不要补全文档没写的步骤。
4. 系统级前置条件或安装注意事项（如果资料写明）。
输出 3 到 7 条中文 findings，每条只表达一个结论。依赖版本、命令等内容应尽量带对应资料引用。
区分“文档写明的版本要求”和“资料未说明”，不得把猜测当成项目要求。`
}
