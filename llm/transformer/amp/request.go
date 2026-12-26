// 职责: 将 AxonHub 统一 llm.Request 转换为 Amp 内部会话请求、可读执行日志载荷及 POST /import 历史消息格式。
// 关联文件:
//   llm/transformer/amp/constants.go
//   llm/transformer/amp/session.go
//   llm/transformer/amp/outbound.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   插件工具必须显式设置 meta.deferred=false 与 meta.programmaticallyCallable=false，
//   且 agent-definition.tools 直接传工具名列表（不加 exclude），避免触发 Amp 的 tool_search/code_exec 包装器，
//   同时允许调用方自定义名为 tool_search 的工具。
//   POST /import 的 tool_use id 需满足 ^TU-[A-Za-z0-9]{22}$，这里做确定性归一化映射。
//   连续 user 消息与紧随 tool_result 的 user 消息会合并为单条 Amp user 消息，
//   防止 POST /import 尾部出现多余未回复 user 消息导致 Amp 自动触发错位推理。

package amp

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/looplj/axonhub/llm"
)

type ampMessage struct {
	Role       string           `json:"role"`
	Text       string           `json:"text,omitempty"`
	Images     []ampImage       `json:"images,omitempty"`
	Thinking   string           `json:"thinking,omitempty"`
	Signature  string           `json:"signature,omitempty"`
	ToolCalls  []ampToolCall    `json:"tool_calls,omitempty"`
	ToolCallID string           `json:"tool_call_id,omitempty"`
	ToolName   string           `json:"tool_name,omitempty"`
	IsError    bool             `json:"is_error,omitempty"`
}

type ampImage struct {
	MediaType string `json:"media_type"`
	Data      string `json:"data"` // base64 without data: prefix
	URL       string `json:"url,omitempty"`
}

type ampToolCall struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// ampChatRequest is the JSON-safe request representation serialized onto httpclient.Request.Body.
// It is directly readable in AxonHub's RequestExecution.request_body AND parsed by ampExecutor.
type ampChatRequest struct {
	Protocol        string           `json:"protocol"`
	Model           string           `json:"model"`
	SessionKey      string           `json:"session_key,omitempty"`
	ReasoningEffort string           `json:"reasoning_effort,omitempty"`
	Temperature     *float64         `json:"temperature,omitempty"`
	MaxTokens       *int64           `json:"max_tokens,omitempty"`
	SystemPrompt    string           `json:"system_prompt,omitempty"`
	ToolChoice      string           `json:"tool_choice,omitempty"`
	Tools           []ToolDefinition `json:"tools,omitempty"`
	ToolNames       []string         `json:"tool_names,omitempty"`
	CustomToolNames []string         `json:"custom_tool_names,omitempty"`
	Messages        []ampMessage     `json:"messages"`
	Environment     ampLoggedEnv     `json:"environment"`
	Stream          bool             `json:"stream"`
}

type ampLoggedEnv struct {
	Hostname         string `json:"hostname"`
	WorkingDirectory string `json:"working_directory"`
	ProjectDisplay   string `json:"project_display"`
}

func buildAmpChatRequest(req *llm.Request, hostname, workspacePath, projectDisplay string) (*ampChatRequest, error) {
	if req == nil {
		return nil, errors.New("amp request is nil")
	}
	model := normalizeAmpModelID(req.Model)
	if model == "" {
		return nil, errors.New("model is required for Amp channel")
	}

	var sysParts []string
	var conv []ampMessage

	for _, m := range req.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		switch role {
		case "system", "developer":
			if txt := extractMessageText(m); txt != "" {
				sysParts = append(sysParts, txt)
			}
		case "user":
			txt, imgs := extractMessageTextAndImages(m)
			if txt != "" || len(imgs) > 0 {
				// Merge consecutive user messages (e.g. client-injected <system-reminder> followed by
				// the real user prompt) so cold-start POST /import never leaves an unanswered trailing
				// user message that causes Amp to auto-start an off-topic turn.
				if len(conv) > 0 && conv[len(conv)-1].Role == "user" {
					prev := &conv[len(conv)-1]
					if txt != "" {
						if prev.Text != "" {
							prev.Text += "\n\n" + txt
						} else {
							prev.Text = txt
						}
					}
					prev.Images = append(prev.Images, imgs...)
				} else {
					conv = append(conv, ampMessage{
						Role:   "user",
						Text:   txt,
						Images: imgs,
					})
				}
			}
		case "assistant":
			am := ampMessage{
				Role: "assistant",
				Text: extractMessageText(m),
			}
			if m.ReasoningContent != nil && *m.ReasoningContent != "" {
				am.Thinking = *m.ReasoningContent
			}
			if m.ReasoningSignature != nil && *m.ReasoningSignature != "" {
				am.Signature = *m.ReasoningSignature
			}
			for _, tc := range m.ToolCalls {
				if tc.Type == llm.ToolTypeResponsesCustomTool && tc.ResponseCustomToolCall != nil {
					callID := tc.ResponseCustomToolCall.CallID
					if callID == "" {
						callID = tc.ID
					}
					am.ToolCalls = append(am.ToolCalls, ampToolCall{
						ID:        callID,
						Name:      tc.ResponseCustomToolCall.Name,
						Arguments: wrapCustomToolInput(tc.ResponseCustomToolCall.Input),
					})
					continue
				}
				am.ToolCalls = append(am.ToolCalls, ampToolCall{
					ID:        tc.ID,
					Name:      tc.Function.Name,
					Arguments: tc.Function.Arguments,
				})
			}
			// Merge consecutive assistant messages (e.g. OpenAI Responses emits assistant
			// output_text and function_call as separate items) to match Amp's single-message turn shape.
			if len(conv) > 0 && conv[len(conv)-1].Role == "assistant" {
				prev := &conv[len(conv)-1]
				if am.Text != "" {
					if prev.Text != "" {
						prev.Text += "\n" + am.Text
					} else {
						prev.Text = am.Text
					}
				}
				if am.Thinking != "" {
					if prev.Thinking != "" {
						prev.Thinking += "\n" + am.Thinking
					} else {
						prev.Thinking = am.Thinking
					}
				}
				if am.Signature != "" && prev.Signature == "" {
					prev.Signature = am.Signature
				}
				prev.ToolCalls = append(prev.ToolCalls, am.ToolCalls...)
			} else {
				conv = append(conv, am)
			}
		case "tool":
			id := ""
			if m.ToolCallID != nil {
				id = *m.ToolCallID
			}
			conv = append(conv, ampMessage{
				Role:       "tool",
				ToolCallID: id,
				Text:       extractMessageText(m),
				IsError:    m.ToolCallIsError != nil && *m.ToolCallIsError,
			})
		}
	}

	if len(conv) == 0 {
		return nil, errors.New("amp request requires at least one non-system message")
	}

	// Build Amp tool definitions: deferred=false + programmaticallyCallable=false avoids
	// code_exec/tool_search wrappers and lets caller custom tools named "tool_search" run directly.
	var tools []ToolDefinition
	toolNames := []string{}
	var customToolNames []string
	seenTools := make(map[string]struct{})
	for _, t := range req.Tools {
		name := ""
		desc := ""
		isCustom := false
		var schema map[string]any
		switch {
		case t.Type == llm.ToolTypeResponsesCustomTool && t.ResponseCustomTool != nil:
			isCustom = true
			name = strings.TrimSpace(t.ResponseCustomTool.Name)
			desc = buildCustomToolDescription(t.ResponseCustomTool)
			schema = map[string]any{
				"type": "object",
				"properties": map[string]any{
					"input": map[string]any{"type": "string"},
				},
				"required": []string{"input"},
			}
		default:
			name = strings.TrimSpace(t.Function.Name)
			desc = t.Function.Description
			if len(t.Function.Parameters) > 0 {
				_ = json.Unmarshal(t.Function.Parameters, &schema)
			}
		}
		if name == "" {
			continue
		}
		if _, dup := seenTools[name]; dup {
			continue
		}
		seenTools[name] = struct{}{}
		if schema == nil {
			schema = map[string]any{"type": "object", "properties": map[string]any{}}
		}
		if _, hasType := schema["type"]; !hasType {
			schema["type"] = "object"
		}
		tools = append(tools, ToolDefinition{
			Name:        name,
			Description: desc,
			InputSchema: schema,
			Source:      map[string]any{"plugin": "axonhub"},
			Meta: map[string]any{
				"deferred":                 false,
				"programmaticallyCallable": false,
			},
		})
		toolNames = append(toolNames, name)
		if isCustom {
			customToolNames = append(customToolNames, name)
		}
	}

	// Handle tool_choice semantics.
	toolChoiceStr := ""
	if req.ToolChoice != nil {
		if req.ToolChoice.ToolChoice != nil {
			toolChoiceStr = strings.TrimSpace(*req.ToolChoice.ToolChoice)
		} else if req.ToolChoice.NamedToolChoice != nil && req.ToolChoice.NamedToolChoice.Function.Name != "" {
			toolChoiceStr = "function:" + req.ToolChoice.NamedToolChoice.Function.Name
		}
	}
	if strings.EqualFold(toolChoiceStr, "none") {
		tools = nil
		toolNames = []string{}
		customToolNames = nil
	}

	if req.ResponseFormat != nil && req.ResponseFormat.Type == "json_object" {
		sysParts = append(sysParts, "You must respond with valid JSON only.")
	} else if req.ResponseFormat != nil && req.ResponseFormat.Type == "json_schema" && len(req.ResponseFormat.JSONSchema) > 0 {
		sysParts = append(sysParts, "You must respond with valid JSON matching this JSON schema:\n"+string(req.ResponseFormat.JSONSchema))
	}

	effort := normalizeReasoningEffort(req.ReasoningEffort)
	stream := req.Stream != nil && *req.Stream

	sessionKey := ""
	if req.PromptCacheKey != nil && strings.TrimSpace(*req.PromptCacheKey) != "" {
		sessionKey = strings.TrimSpace(*req.PromptCacheKey)
	} else if req.Metadata != nil {
		if sid := strings.TrimSpace(req.Metadata["session_id"]); sid != "" {
			sessionKey = sid
		} else if cid := strings.TrimSpace(req.Metadata["conversation_id"]); cid != "" {
			sessionKey = cid
		}
	}

	return &ampChatRequest{
		Protocol:        "amp/thread_actor",
		Model:           model,
		SessionKey:      sessionKey,
		ReasoningEffort: effort,
		Temperature:     req.Temperature,
		MaxTokens:       req.MaxTokens,
		SystemPrompt:    strings.Join(sysParts, "\n\n"),
		ToolChoice:      toolChoiceStr,
		Tools:           tools,
		ToolNames:       toolNames,
		CustomToolNames: customToolNames,
		Messages:        conv,
		Environment: ampLoggedEnv{
			Hostname:         hostname,
			WorkingDirectory: workspacePath,
			ProjectDisplay:   projectDisplay,
		},
		Stream: stream,
	}, nil
}

func normalizeReasoningEffort(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "none", "minimal", "low", "medium", "high", "xhigh", "max", "persistent":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return ""
	}
}

// normalizeAmpModelID ensures Amp agent-definition.model uses a valid "provider/model" identifier
// (required by Amp's Zod schema /^(?!\/)(?!.*\/\/)\S+\/\S+$/).
func normalizeAmpModelID(raw string) string {
	m := strings.TrimSpace(raw)
	if m == "" || strings.Contains(m, "/") {
		return m
	}
	lower := strings.ToLower(m)
	switch {
	case strings.HasPrefix(lower, "claude-"):
		return "anthropic/" + m
	case strings.HasPrefix(lower, "gpt-"),
		strings.HasPrefix(lower, "o1"),
		strings.HasPrefix(lower, "o3"),
		strings.HasPrefix(lower, "o4"),
		strings.HasPrefix(lower, "codex"):
		return "openai/" + m
	case strings.HasPrefix(lower, "gemini-"):
		return "google-vertex/" + m
	case strings.HasPrefix(lower, "deepseek-"):
		return "deepseek/" + m
	case strings.HasPrefix(lower, "glm-"):
		return "zhipuai/" + m
	case strings.HasPrefix(lower, "grok-"):
		return "xai/" + m
	default:
		return m
	}
}

func buildCustomToolDescription(ct *llm.ResponseCustomTool) string {
	if ct == nil {
		return ""
	}
	desc := strings.TrimSpace(ct.Description)
	if ct.Format == nil || strings.TrimSpace(ct.Format.Definition) == "" {
		return desc
	}
	var sb strings.Builder
	if desc != "" {
		sb.WriteString(desc)
		sb.WriteString("\n\n")
	}
	sb.WriteString("Put the full freeform tool input string in the \"input\" field.")
	if ct.Format.Syntax != "" {
		sb.WriteString(" Input grammar (")
		sb.WriteString(ct.Format.Syntax)
		sb.WriteString("):\n")
	} else {
		sb.WriteString(" Input format:\n")
	}
	sb.WriteString(ct.Format.Definition)
	return sb.String()
}

func wrapCustomToolInput(input string) string {
	b, _ := json.Marshal(map[string]string{"input": input})
	return string(b)
}

func unwrapCustomToolInput(rawJSON string) (string, error) {
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" {
		return "", errors.New("custom tool call missing JSON input wrapper")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return "", fmt.Errorf("custom tool call arguments must be a JSON object: %w", err)
	}
	rawInput, ok := obj["input"]
	if !ok {
		return "", errors.New("custom tool call JSON object missing required \"input\" field")
	}
	var text string
	if err := json.Unmarshal(rawInput, &text); err != nil {
		return "", fmt.Errorf("custom tool call \"input\" field must be a string: %w", err)
	}
	return text, nil
}

func extractMessageText(m llm.Message) string {
	txt, _ := extractMessageTextAndImages(m)
	return txt
}

func extractMessageTextAndImages(m llm.Message) (string, []ampImage) {
	if m.Content.Content != nil && *m.Content.Content != "" && len(m.Content.MultipleContent) == 0 {
		return *m.Content.Content, nil
	}
	var parts []string
	var imgs []ampImage
	for _, p := range m.Content.MultipleContent {
		switch p.Type {
		case "text", "input_text", "output_text":
			if p.Text != nil && *p.Text != "" {
				parts = append(parts, *p.Text)
			}
		case "image_url":
			if p.ImageURL != nil && p.ImageURL.URL != "" {
				if img, ok := parseDataURLImage(p.ImageURL.URL); ok {
					imgs = append(imgs, img)
				} else {
					imgs = append(imgs, ampImage{URL: p.ImageURL.URL})
				}
			}
		}
	}
	if len(parts) == 0 && m.Content.Content != nil {
		return *m.Content.Content, imgs
	}
	return strings.Join(parts, "\n"), imgs
}

func parseDataURLImage(raw string) (ampImage, bool) {
	if !strings.HasPrefix(raw, "data:") {
		return ampImage{}, false
	}
	rest := strings.TrimPrefix(raw, "data:")
	meta, data, ok := strings.Cut(rest, ",")
	if !ok || data == "" {
		return ampImage{}, false
	}
	mediaType := "image/png"
	if semi, _, hasSemi := strings.Cut(meta, ";"); hasSemi && semi != "" {
		mediaType = semi
	} else if meta != "" {
		mediaType = meta
	}
	return ampImage{
		MediaType: mediaType,
		Data:      data,
	}, true
}

func normalizeAmpImageMediaType(raw string) (mediaType, ext string) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "image/jpeg", "image/jpg":
		return "image/jpeg", "jpg"
	case "image/gif":
		return "image/gif", "gif"
	case "image/webp":
		return "image/webp", "webp"
	default:
		return "image/png", "png"
	}
}

func buildUserContentBlocks(m ampMessage) []map[string]any {
	var blocks []map[string]any
	if m.Text != "" {
		blocks = append(blocks, map[string]any{
			"type": "text",
			"text": m.Text,
		})
	}
	for idx, img := range m.Images {
		if img.Data != "" {
			// Amp threadActor image schema (_Ve) requires camelCase "mediaType" and non-empty "sourcePath".
			mediaType, ext := normalizeAmpImageMediaType(img.MediaType)
			blocks = append(blocks, map[string]any{
				"type": "image",
				"source": map[string]any{
					"type":      "base64",
					"mediaType": mediaType,
					"data":      img.Data,
				},
				"sourcePath": fmt.Sprintf("image-%d.%s", idx+1, ext),
			})
		} else if img.URL != "" {
			u := strings.TrimSpace(img.URL)
			if strings.HasPrefix(u, "https://") || strings.HasPrefix(u, "http://") {
				blocks = append(blocks, map[string]any{
					"type": "image",
					"source": map[string]any{
						"type": "url",
						"url":  u,
					},
					"sourcePath": u,
				})
			} else {
				blocks = append(blocks, map[string]any{
					"type": "text",
					"text": "[Image: " + u + "]",
				})
			}
		}
	}
	if len(blocks) == 0 {
		blocks = append(blocks, map[string]any{"type": "text", "text": " "})
	}
	return blocks
}

// buildImportMessages converts prior conversation turns into Amp's native POST /import format.
func buildImportMessages(msgs []ampMessage) ([]map[string]any, bool) {
	if len(msgs) == 0 {
		return nil, false
	}
	idMap := make(map[string]string)
	normalizeID := func(orig string) string {
		if orig == "" {
			return NewToolUseID()
		}
		if mapped, ok := idMap[orig]; ok {
			return mapped
		}
		if isValidAmpToolID(orig) {
			idMap[orig] = orig
			return orig
		}
		mapped := deterministicAmpToolID(orig)
		idMap[orig] = mapped
		return mapped
	}

	var out []map[string]any
	var pendingToolResults []map[string]any
	flushToolResults := func() {
		if len(pendingToolResults) == 0 {
			return
		}
		out = append(out, map[string]any{
			"role":      "user",
			"messageId": NewMessageID(),
			"content":   pendingToolResults,
		})
		pendingToolResults = nil
	}

	for _, m := range msgs {
		switch m.Role {
		case "user":
			content := make([]map[string]any, 0, len(pendingToolResults)+len(m.Images)+1)
			if len(pendingToolResults) > 0 {
				// Amp's user content schema (Dmr) natively permits [tool_result..., text, image...]
				// in one user message; combining avoids consecutive role:"user" turns on /import.
				content = append(content, pendingToolResults...)
				pendingToolResults = nil
			}
			content = append(content, buildUserContentBlocks(m)...)
			if len(out) > 0 && out[len(out)-1]["role"] == "user" {
				if prevContent, ok := out[len(out)-1]["content"].([]map[string]any); ok {
					out[len(out)-1]["content"] = append(prevContent, content...)
					continue
				}
			}
			out = append(out, map[string]any{
				"role":      "user",
				"messageId": NewMessageID(),
				"content":   content,
			})
		case "assistant":
			flushToolResults()
			var blocks []map[string]any
			if m.Thinking != "" && m.Signature != "" {
				blocks = append(blocks, map[string]any{
					"type":      "thinking",
					"thinking":  m.Thinking,
					"signature": m.Signature,
				})
			}
			if m.Text != "" {
				blocks = append(blocks, map[string]any{
					"type": "text",
					"text": m.Text,
				})
			}
			for _, tc := range m.ToolCalls {
				var inputObj any
				if tc.Arguments != "" {
					if err := json.Unmarshal([]byte(tc.Arguments), &inputObj); err != nil {
						inputObj = map[string]any{"raw": tc.Arguments}
					}
				}
				if inputObj == nil {
					inputObj = map[string]any{}
				}
				blocks = append(blocks, map[string]any{
					"type":     "tool_use",
					"id":       normalizeID(tc.ID),
					"name":     tc.Name,
					"complete": true,
					"input":    inputObj,
				})
			}
			if len(blocks) == 0 {
				blocks = append(blocks, map[string]any{"type": "text", "text": ""})
			}
			out = append(out, map[string]any{
				"role":      "assistant",
				"messageId": NewMessageID(),
				"content":   blocks,
				"state":     map[string]any{"type": "complete"},
			})
		case "tool":
			run := map[string]any{
				"status": "done",
				"result": m.Text,
			}
			if m.IsError {
				run = map[string]any{
					"status": "error",
					"error":  map[string]any{"message": m.Text},
				}
			}
			pendingToolResults = append(pendingToolResults, map[string]any{
				"type":      "tool_result",
				"toolUseID": normalizeID(m.ToolCallID),
				"run":       run,
			})
		}
	}
	flushToolResults()
	return out, len(out) > 0
}

// formatHistoryFallback serializes prior conversation messages into a plain transcript
// only if native POST /import fails unexpectedly.
func formatHistoryFallback(msgs []ampMessage) string {
	var b strings.Builder
	b.WriteString("[Conversation History]\n")
	for _, m := range msgs {
		switch m.Role {
		case "user":
			b.WriteString("User: ")
			b.WriteString(m.Text)
			b.WriteString("\n")
		case "assistant":
			if m.Text != "" {
				b.WriteString("Assistant: ")
				b.WriteString(m.Text)
				b.WriteString("\n")
			}
			for _, tc := range m.ToolCalls {
				fmt.Fprintf(&b, "Assistant called tool %s(%s) [id=%s]\n", tc.Name, tc.Arguments, tc.ID)
			}
		case "tool":
			fmt.Fprintf(&b, "Tool result [id=%s]: %s\n", m.ToolCallID, m.Text)
		}
	}
	b.WriteString("[End History]\nContinue naturally as the assistant.")
	return b.String()
}

func isValidAmpToolID(id string) bool {
	if !strings.HasPrefix(id, "TU-") || len(id) != 25 {
		return false
	}
	for i := 3; i < len(id); i++ {
		c := id[i]
		if !((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) {
			return false
		}
	}
	return true
}

func deterministicAmpToolID(orig string) string {
	sum := sha256.Sum256([]byte("amp-tu:" + orig))
	b := make([]byte, 22)
	for i := 0; i < 22; i++ {
		b[i] = base62Alphabet[int(sum[i])%len(base62Alphabet)]
	}
	return "TU-" + string(b)
}

func computeToolSignature(tools []ToolDefinition) string {
	if len(tools) == 0 {
		return ""
	}
	names := make([]string, len(tools))
	for i, t := range tools {
		names[i] = t.Name
	}
	sort.Strings(names)
	b, _ := json.Marshal(tools)
	sum := sha256.Sum256(append([]byte(strings.Join(names, ",")), b...))
	return fmt.Sprintf("%x", sum[:12])
}

func mergeAmpUserMessages(msgs []ampMessage) (ampMessage, bool) {
	var merged ampMessage
	found := false
	for _, m := range msgs {
		if m.Role != "user" {
			continue
		}
		if !found {
			merged = ampMessage{Role: "user"}
			found = true
		}
		if m.Text != "" {
			if merged.Text != "" {
				merged.Text += "\n\n" + m.Text
			} else {
				merged.Text = m.Text
			}
		}
		merged.Images = append(merged.Images, m.Images...)
	}
	return merged, found
}

// isEphemeralAuxRequest identifies short-lived auxiliary or side-channel requests
// (e.g. omp /btw side-channel queries, composer predictions, title/recap generators)
// that must never hijack main pooled threads and should be archived once completed.
func isEphemeralAuxRequest(req *ampChatRequest) bool {
	if req == nil {
		return false
	}
	lowerSys := strings.ToLower(req.SystemPrompt)
	lastUserText := ""
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role == "user" {
			lastUserText = req.Messages[i].Text
			break
		}
	}
	lowerUser := strings.ToLower(lastUserText)

	// Side-channel /btw, composer-prediction, and compaction handoff requests are ephemeral
	// even when carrying read-only tools or multi-turn conversation history.
	if strings.Contains(lowerSys, "ephemeral side-channel turn") ||
		strings.Contains(lowerUser, "ephemeral side-channel turn") ||
		(strings.Contains(lowerUser, "<btw>") && strings.Contains(lowerUser, "</btw>")) ||
		strings.Contains(lowerUser, "<composer-prediction>") ||
		strings.Contains(lowerSys, "composer-prediction") ||
		strings.Contains(lowerUser, "write a handoff document for another instance") ||
		strings.Contains(lowerSys, "write a handoff document for another instance") {
		return true
	}

	// Tool-less background utility prompts (title generation, topic classification, recap, next-prompt prediction).
	if len(req.Tools) == 0 {
		for _, marker := range []string{
			"generate a short title",
			"generate a concise title",
			"generate a title",
			"write a 5-10 word title",
			"session title",
			"thread title",
			"conversation title",
			"new conversation topic",
			"isnewtopic",
			"predict the next",
			"prompt suggestion",
			"conversation recap",
		} {
			if strings.Contains(lowerSys, marker) {
				return true
			}
		}
		if strings.Contains(lowerUser, "<title>") && strings.Contains(lowerUser, "</title>") {
			return true
		}
		if len(req.Messages) == 1 && req.Messages[0].Role == "user" {
			for _, marker := range []string{
				"generate a short title",
				"generate a concise title",
				"session title",
				"thread title",
				"conversation title",
				"conversation recap",
			} {
				if strings.Contains(lowerUser, marker) {
					return true
				}
			}
			if strings.Contains(lowerUser, "<chat>") && strings.Contains(lowerUser, "</chat>") &&
				(strings.Contains(lowerSys, "title") || strings.Contains(lowerUser, "title") || strings.Contains(lowerSys, "summary")) {
				return true
			}
		}
	}

	return false
}

// isSystemEnvelopeOnly reports whether text consists solely of one or more
// <system-reminder>...</system-reminder>, <system-notice>...</system-notice>,
// and/or <irc>...</irc> blocks.
func isSystemEnvelopeOnly(text string) bool {
	s := strings.TrimSpace(text)
	if s == "" {
		return false
	}
	found := false
	for len(s) > 0 {
		lower := strings.ToLower(s)
		var closeTag string
		switch {
		case strings.HasPrefix(lower, "<system-reminder>"):
			closeTag = "</system-reminder>"
		case strings.HasPrefix(lower, "<system-notice>"):
			closeTag = "</system-notice>"
		case strings.HasPrefix(lower, "<irc>"):
			closeTag = "</irc>"
		default:
			return false
		}
		endIdx := strings.Index(lower, closeTag)
		if endIdx < 0 {
			return false
		}
		found = true
		s = strings.TrimSpace(s[endIdx+len(closeTag):])
	}
	return found
}
