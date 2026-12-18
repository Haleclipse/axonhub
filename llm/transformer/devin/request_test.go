// 职责: 验证 Devin 请求映射（系统提示改写、工具说明搬移、推理续接作用域、中途 system 与附件约束）。
// 关联文件:
//   llm/transformer/devin/request.go
//   llm/transformer/devin/catalog.go

package devin

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/llm"
)

func TestCatalog_ModelUIDAndEfforts(t *testing.T) {
	require.Equal(t, "gpt-6-3-astra-high", ModelUID("gpt-6.3-astra", "high"))
	require.Equal(t, "gpt-6-3-astra-low", ModelUID("gpt-6.3-astra", "none"))
	require.Equal(t, "gpt-6-sol-none", ModelUID("gpt-6-sol", "none"))
	require.Equal(t, "gpt-6-sol-low", ModelUID("gpt-6-sol", "minimal"))
	require.Equal(t, "gpt-6-sol-medium", ModelUID("gpt-6-sol", "unknown"))
	require.Equal(t, []string{"low", "medium", "high", "xhigh", "max"}, SupportedEfforts("gpt-6.3-astra"))
	require.Equal(t, []string{"none", "low", "medium", "high", "xhigh", "max"}, SupportedEfforts("gpt-6-sol"))
	require.True(t, IsPlanModel("gpt-6.3-astra"))
	require.False(t, IsPlanModel("swe-2.1"))
}

func TestDevinIdentity_RewritesAndDrops(t *testing.T) {
	in := strings.Join([]string{
		"You are Codex in /home/user/.codex/config.toml.",
		"Codex refers to the open-source agentic coding interface.",
		"Don't output ANSI escape codes directly.",
	}, "\n")
	out := DevinIdentity(in)
	require.Contains(t, out, "You are Devin in /home/user/.codex/config.toml.")
	require.NotContains(t, out, "open-source agentic coding interface")
	require.Contains(t, out, "terminal color codes")
}

func TestBuildChatRequest_MidSystemAndSplitDeveloper(t *testing.T) {
	req := &llm.Request{
		Model: "gpt-6.3-astra",
		Messages: []llm.Message{
			{Role: "system", Content: llm.MessageContent{Content: lo.ToPtr("BASE PROMPT")}},
			{Role: "developer", Content: llm.MessageContent{Content: lo.ToPtr("PROJECT PERMS")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hello")}},
			{Role: "assistant", ToolCalls: []llm.ToolCall{{
				ID:       "call_1",
				Type:     llm.ToolTypeFunction,
				Function: llm.FunctionCall{Name: "get_weather", Arguments: `{"city":"SH"}`},
			}}},
			{Role: "system", Content: llm.MessageContent{Content: lo.ToPtr("MID REMINDER")}},
			{Role: "tool", ToolCallID: lo.ToPtr("call_1"), Content: llm.MessageContent{Content: lo.ToPtr("sunny")}},
		},
		Tools: []llm.Tool{{
			Type: llm.ToolTypeFunction,
			Function: llm.Function{
				Name:        "get_weather",
				Description: "Get weather for a city",
				Parameters:  json.RawMessage(`{"type":"object","properties":{"city":{"type":"string","description":"City name","encrypted":true}},"required":["city"]}`),
			},
		}},
	}

	got, err := buildChatRequest(req, "acct-1", NewSessionState())
	require.NoError(t, err)
	// Only first leading system block remains in system_prompt (+ # Tool descriptions).
	require.Contains(t, got.SystemPrompt, "BASE PROMPT")
	require.NotContains(t, got.SystemPrompt, "PROJECT PERMS")
	require.NotContains(t, got.SystemPrompt, "MID REMINDER")
	require.Contains(t, got.SystemPrompt, "# Tool descriptions")
	require.Contains(t, got.SystemPrompt, `<tool name="get_weather">`)
	require.Contains(t, got.SystemPrompt, "- city (string, required): City name")
	// Tool schema itself must have annotations stripped.
	require.NotContains(t, got.Tools[0].Parameters, `"description"`)
	require.NotContains(t, got.Tools[0].Parameters, `"encrypted"`)
	// Second leading developer block becomes turn 0 with cache_breakpoint=true.
	require.Equal(t, uint64(1), got.Prompts[0].Turn.Source)
	require.Equal(t, "PROJECT PERMS", got.Prompts[0].Turn.Text)
	require.True(t, got.Prompts[0].Turn.CacheBreakpoint)
	// Mid-conversation system between tool call and tool result is deferred until after tool result.
	require.Equal(t, uint64(4), got.Prompts[3].Turn.Source)
	require.Equal(t, "call_1", got.Prompts[3].Turn.ToolCallID)
	require.Equal(t, uint64(1), got.Prompts[4].Turn.Source)
	require.Equal(t, "MID REMINDER", got.Prompts[4].Turn.Text)
}

func TestBuildChatRequest_ReasoningReplayAndOriginScope(t *testing.T) {
	sigV2 := EncodeReasoning(ReasoningPayload{
		Thinking:      "step 1",
		Signature:     []byte(`{"id":"rs_1"}`),
		SignatureType: "openai_rs",
		Origin:        reasoningOrigin("acct-1", "gpt-6.3-astra"),
	})
	require.True(t, strings.HasPrefix(sigV2, reasoningPrefixV2))
	decoded, ok := DecodeReasoning(sigV2)
	require.True(t, ok)
	require.Equal(t, "step 1", decoded.Thinking)
	require.Equal(t, `{"id":"rs_1"}`, string(decoded.Signature))

	// Same account/model keeps signature; different account drops it.
	req := &llm.Request{
		Model: "gpt-6.3-astra",
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("q1")}},
			{
				Role:    "assistant",
				Content: llm.MessageContent{Content: lo.ToPtr("a1")},
				ReasoningItems: []llm.ReasoningItem{{
					Content:   "step 1",
					Signature: sigV2,
				}},
			},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("q2")}},
		},
	}
	same, err := buildChatRequest(req, "acct-1", nil)
	require.NoError(t, err)
	require.Equal(t, `{"id":"rs_1"}`, string(same.Prompts[1].Turn.Signature))

	other, err := buildChatRequest(req, "acct-2", nil)
	require.NoError(t, err)
	require.Empty(t, other.Prompts[1].Turn.Signature)

	// Reassemble split cprdevin.part.v1. chunks.
	var p reasoningParts
	_, done := p.push(reasoningPartPrefix + "t1.0.2." + sigV2[:10])
	require.False(t, done)
	whole, done := p.push(reasoningPartPrefix + "t1.1.2." + sigV2[10:])
	require.True(t, done)
	require.Equal(t, sigV2, whole)
}

func TestBuildChatRequest_UnsupportedAttachmentPolicy(t *testing.T) {
	// Current user turn with remote image URL fails with ErrUnsupportedAttachment.
	curr := &llm.Request{
		Model: "gpt-6.3-astra",
		Messages: []llm.Message{{
			Role: "user",
			Content: llm.MessageContent{MultipleContent: []llm.MessageContentPart{
				{Type: "image_url", ImageURL: &llm.ImageURL{URL: "https://example.com/a.png"}},
			}},
		}},
	}
	_, err := buildChatRequest(curr, "acct-1", nil)
	require.ErrorIs(t, err, ErrUnsupportedAttachment)

	// Historical remote image URL is replaced with an omission note.
	hist := &llm.Request{
		Model: "gpt-6.3-astra",
		Messages: []llm.Message{
			{
				Role: "user",
				Content: llm.MessageContent{MultipleContent: []llm.MessageContentPart{
					{Type: "text", Text: lo.ToPtr("see")},
					{Type: "image_url", ImageURL: &llm.ImageURL{URL: "https://example.com/a.png"}},
				}},
			},
			{Role: "assistant", Content: llm.MessageContent{Content: lo.ToPtr("ok")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("follow up")}},
		},
	}
	got, err := buildChatRequest(hist, "acct-1", nil)
	require.NoError(t, err)
	require.Contains(t, got.Prompts[0].Turn.Text, omittedAttachNote)
}

func TestBuildToolSection_TruncationThresholds(t *testing.T) {
	big := strings.Repeat("a", 50_000)
	docs := []toolDoc{
		{name: "t1", description: big},
		{name: "t2", description: big},
	}
	compact := buildToolSection(docs)
	require.Contains(t, compact, "# Tool descriptions")
	require.Less(t, len(compact), toolSectionSoftBytes)

	many := make([]toolDoc, 800)
	for i := range many {
		many[i] = toolDoc{name: "tool_x", description: strings.Repeat("b", 500)}
	}
	hard := buildToolSection(many)
	require.True(t, strings.HasPrefix(hard, "# Available tools: "))
}

func TestDevinIdentity_CJKPunctuation(t *testing.T) {
	in := "你是 Codex。请使用“Codex”，但不要改动 /path/Codex/file 或 ~/.codex/config。"
	out := DevinIdentity(in)
	require.Equal(t, "你是 Devin。请使用“Devin”，但不要改动 /path/Codex/file 或 ~/.codex/config。", out)
}

func TestBuildChatRequest_ToolMemoryRestore(t *testing.T) {
	state := NewSessionState()
	baseReq := func(tools []llm.Tool, choice *llm.ToolChoice, model, sys, cacheKey string) *llm.Request {
		return &llm.Request{
			Model:          model,
			PromptCacheKey: lo.ToPtr(cacheKey),
			Messages: []llm.Message{
				{Role: "system", Content: llm.MessageContent{Content: lo.ToPtr(sys)}},
				{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}},
			},
			Tools:      tools,
			ToolChoice: choice,
		}
	}

	tool := llm.Tool{
		Type: llm.ToolTypeFunction,
		Function: llm.Function{
			Name:        "get_weather",
			Description: "Fetch weather",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}}}`),
		},
	}

	// First turn remembers tools + docs.
	first, err := buildChatRequest(baseReq([]llm.Tool{tool}, nil, "gpt-6.3-astra", "SYS", "ck-1"), "acct-1", state)
	require.NoError(t, err)
	require.Len(t, first.Tools, 1)
	require.Contains(t, first.SystemPrompt, "# Tool descriptions")
	require.Equal(t, uint64(0), state.RestoredCount())

	// Second turn omits tools with auto/nil tool_choice -> restores tools + docs and pins tool_choice=none.
	second, err := buildChatRequest(baseReq(nil, nil, "gpt-6.3-astra", "SYS", "ck-1"), "acct-1", state)
	require.NoError(t, err)
	require.Len(t, second.Tools, 1)
	require.Equal(t, "get_weather", second.Tools[0].Name)
	require.Equal(t, &ToolChoice{Mode: "none"}, second.ToolChoice)
	require.Equal(t, first.SystemPrompt, second.SystemPrompt)
	require.Equal(t, uint64(1), state.RestoredCount())

	// Non-restorable tool_choice ("required") must not restore.
	third, err := buildChatRequest(baseReq(nil, &llm.ToolChoice{ToolChoice: lo.ToPtr("required")}, "gpt-6.3-astra", "SYS", "ck-1"), "acct-1", state)
	require.NoError(t, err)
	require.Empty(t, third.Tools)
	require.Equal(t, uint64(1), state.RestoredCount())

	// Different model or empty cache key must not restore.
	diffModel, err := buildChatRequest(baseReq(nil, nil, "gpt-6-sol", "SYS", "ck-1"), "acct-1", state)
	require.NoError(t, err)
	require.Empty(t, diffModel.Tools)

	noKey, err := buildChatRequest(baseReq(nil, nil, "gpt-6.3-astra", "SYS", ""), "acct-1", state)
	require.NoError(t, err)
	require.Empty(t, noKey.Tools)
}

func TestBuildChatRequest_CompactionAndConsecutiveReasoningAndNamespaceChoice(t *testing.T) {
	// Compaction part round-trip + foreign fallback without failing as unsupported attachment.
	compacted := EncodeCompaction("earlier work summary")
	sig1 := EncodeReasoning(ReasoningPayload{Thinking: "thought 1", Signature: []byte("sig1"), SignatureType: "openai_rs", Origin: reasoningOrigin("acct-1", "gpt-6.3-astra")})
	sig2 := EncodeReasoning(ReasoningPayload{Thinking: "thought 2", Signature: []byte("sig2"), SignatureType: "openai_rs", Origin: reasoningOrigin("acct-1", "gpt-6.3-astra")})
	req := &llm.Request{
		Model: "gpt-6.3-astra",
		Messages: []llm.Message{
			{
				Role: "user",
				Content: llm.MessageContent{MultipleContent: []llm.MessageContentPart{
					{Type: "compaction", Compact: &llm.CompactContent{EncryptedContent: compacted}},
					{Type: "compaction_summary", Compact: &llm.CompactContent{EncryptedContent: "foreign-opaque-blob"}},
				}},
			},
			{
				Role:           "assistant",
				ReasoningItems: []llm.ReasoningItem{{Content: "thought 1", Signature: sig1}},
				Content:        llm.MessageContent{Content: lo.ToPtr("step 1")},
			},
			{
				Role:               "assistant",
				ReasoningSignature: &sig2,
				Content:            llm.MessageContent{Content: lo.ToPtr("step 2")},
			},
		},
		Tools: []llm.Tool{{
			Type: llm.ToolTypeFunction,
			Function: llm.Function{
				Name:       "browser__open",
				Namespace:  "browser",
				Parameters: json.RawMessage(`{"type":"object"}`),
			},
		}},
		ToolChoice: &llm.ToolChoice{
			NamedToolChoice: &llm.NamedToolChoice{
				Type:     "function",
				Function: llm.ToolFunction{Name: "browser__open"},
			},
		},
	}

	got, err := buildChatRequest(req, "acct-1", nil)
	require.NoError(t, err)
	require.Contains(t, got.Prompts[0].Turn.Text, summaryPrefix+"\nearlier work summary")
	require.Contains(t, got.Prompts[0].Turn.Text, foreignSummaryNote)
	// Consecutive reasoning signatures must produce separate assistant turns instead of overwriting.
	var sigs []string
	for _, p := range got.Prompts {
		if p.Turn.Source == 2 && len(p.Turn.Signature) > 0 {
			sigs = append(sigs, string(p.Turn.Signature))
		}
	}
	require.Equal(t, []string{"sig1", "sig2"}, sigs)
	// Flattened namespace tool_choice resolves cleanly without double prefix.
	require.Equal(t, &ToolChoice{Tool: "browser__open"}, got.ToolChoice)

	// SplitReasoning round-trip through reasoningParts.
	bigPayload := EncodeReasoning(ReasoningPayload{
		Thinking:      strings.Repeat("x", 100),
		Signature:     []byte(strings.Repeat("s", 1000)),
		SignatureType: "openai_rs",
		Origin:        "origin-1",
	})
	chunks := SplitReasoning(bigPayload, "tag1", 200)
	require.Greater(t, len(chunks), 2)
	var acc reasoningParts
	var rebuilt string
	for i, ch := range chunks {
		val, done := acc.push(ch)
		if i < len(chunks)-1 {
			require.False(t, done)
		} else {
			require.True(t, done)
			rebuilt = val
		}
	}
	require.Equal(t, bigPayload, rebuilt)
}
