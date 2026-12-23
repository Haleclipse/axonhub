// 职责: 处理 Codex 放在 input 里、统一请求模型不表示的条目：additional_tools、configuration_update 和 compaction_trigger。
// 关联文件:
//   llm/transformer/devin/request.go
//   llm/transformer/devin/stream.go
//   llm/transformer/openai/responses/request_extensions.go
//   internal/server/orchestrator/outbound.go
// 注意事项:
//   functions 命名空间里可以有 custom 工具（exec、apply_patch），不能只收 function。
//   压缩请求照常带着工具并把 tool_choice 设成 none：去掉工具会让前缀变化，整段缓存不命中。

package devin

import (
	"encoding/json"

	"github.com/looplj/axonhub/llm"
)

// compactionPrompt matches the prompt Codex uses for its local compaction.
const compactionPrompt = `You are performing a CONTEXT CHECKPOINT COMPACTION. Create a handoff summary for another LLM that will resume the task.

Include:
- Current progress and key decisions made
- Important context, constraints, or user preferences
- What remains to be done (clear next steps)
- Any critical data, examples, or references needed to continue

Be concise, structured, and focused on helping the next LLM seamlessly continue the work.`

type codexTool struct {
	Type        string          `json:"type"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
	Tools       []codexTool     `json:"tools"`
	Format      *struct {
		Type       string `json:"type"`
		Syntax     string `json:"syntax"`
		Definition string `json:"definition"`
	} `json:"format"`
}

type codexItems struct {
	tools []codexTool
	// effort is the last reasoning effort set by a configuration_update item.
	effort     string
	compaction bool
}

func readCodexItems(req *llm.Request) codexItems {
	var items codexItems
	if req.ProviderExtensions == nil || req.ProviderExtensions.OpenAIResponses == nil || req.ProviderExtensions.OpenAIResponses.Request == nil {
		return items
	}
	for _, fragment := range req.ProviderExtensions.OpenAIResponses.Request.RawInputItems {
		switch fragment.Type {
		case "additional_tools":
			var item struct {
				Tools []codexTool `json:"tools"`
			}
			if json.Unmarshal(fragment.Raw, &item) == nil {
				items.tools = append(items.tools, item.Tools...)
			}
		case "configuration_update":
			var item struct {
				Reasoning struct {
					Effort string `json:"effort"`
				} `json:"reasoning"`
			}
			if json.Unmarshal(fragment.Raw, &item) == nil && item.Reasoning.Effort != "" {
				items.effort = item.Reasoning.Effort
			}
		case "compaction_trigger":
			items.compaction = true
		}
	}
	return items
}

func (ts *toolSet) addCodexTool(tool codexTool, namespace string) {
	switch tool.Type {
	case "namespace":
		for _, child := range tool.Tools {
			ts.addCodexTool(child, tool.Name)
		}
	case "function", "":
		if tool.Name != "" {
			ts.addTool(tool.Name, routeNamespace(namespace), tool.Description, tool.Parameters, false)
		}
	case "custom":
		if tool.Name == "" {
			return
		}
		custom := &llm.ResponseCustomTool{Name: tool.Name, Description: tool.Description}
		if tool.Format != nil {
			custom.Format = &llm.ResponseCustomToolFormat{
				Type:       tool.Format.Type,
				Syntax:     tool.Format.Syntax,
				Definition: tool.Format.Definition,
			}
		}
		ts.addTool(tool.Name, routeNamespace(namespace), customToolDescription(custom), nil, true)
	}
}
