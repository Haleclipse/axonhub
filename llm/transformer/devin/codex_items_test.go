// 职责: 验证 Codex 的 additional_tools、configuration_update 与远程压缩的请求映射和回复。
// 关联文件:
//   llm/transformer/devin/codex_items.go
//   llm/transformer/devin/request.go
//   llm/transformer/devin/stream.go

package devin

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/streams"
	"github.com/looplj/axonhub/llm/transformer/openai/responses"
)

const codexAdditionalTools = `{"type":"additional_tools","role":"developer","tools":[
	{"type":"namespace","name":"functions","tools":[
		{"type":"custom","name":"exec","description":"Runs code.","format":{"type":"grammar","syntax":"lark","definition":"start: /.+/"}},
		{"type":"function","name":"wait","description":"Waits.","parameters":{"type":"object","properties":{"ms":{"type":"number"}}}}]},
	{"type":"namespace","name":"collaboration","tools":[
		{"type":"function","name":"spawn_agent","description":"Spawns.","parameters":{"type":"object","properties":{}}}]}]}`

func buildFromResponsesBody(t *testing.T, state *SessionState, body string) *ChatRequest {
	t.Helper()
	llmReq, err := responses.NewInboundTransformer().TransformRequest(t.Context(), &httpclient.Request{
		Method:  http.MethodPost,
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(body),
	})
	require.NoError(t, err)
	chatReq, err := buildChatRequest(llmReq, "acct", state)
	require.NoError(t, err)
	return chatReq
}

func toolNames(chatReq *ChatRequest) []string {
	names := make([]string, len(chatReq.Tools))
	for i, tool := range chatReq.Tools {
		names[i] = tool.Name
	}
	return names
}

func TestBuildChatRequest_CodexAdditionalTools(t *testing.T) {
	chatReq := buildFromResponsesBody(t, NewSessionState(), `{"model":"gpt-6.3-astra","input":[`+codexAdditionalTools+`,
		{"role":"user","content":"hi"},
		{"type":"custom_tool_call","call_id":"c1","name":"exec","input":"ls"},
		{"type":"custom_tool_call_output","call_id":"c1","output":"ok"},
		{"type":"function_call","call_id":"c2","namespace":"collaboration","name":"spawn_agent","arguments":"{}"},
		{"type":"function_call_output","call_id":"c2","output":"ok"}]}`)

	require.Equal(t, []string{"exec", "wait", "collaboration__spawn_agent"}, toolNames(chatReq))
	require.Contains(t, chatReq.SystemPrompt, "Input grammar (lark)")
	routes := map[string]ToolRouteKV{}
	for _, route := range chatReq.ToolRoutes {
		routes[route.WireName] = route
	}
	require.True(t, routes["exec"].Custom)
	require.False(t, routes["wait"].Custom)
	require.Equal(t, "collaboration", routes["collaboration__spawn_agent"].Namespace)
	// History calls resolve to the declared tools, not to placeholders.
	require.Equal(t, "exec", chatReq.Prompts[1].Turn.ToolCalls[0].Name)
	require.Equal(t, "collaboration__spawn_agent", chatReq.Prompts[3].Turn.ToolCalls[0].Name)
}

func TestBuildChatRequest_CodexToolsDeclaredTwice(t *testing.T) {
	chatReq := buildFromResponsesBody(t, NewSessionState(), `{"model":"gpt-6.3-astra",
		"tools":[{"type":"function","name":"wait","description":"w","parameters":{"type":"object"}}],
		"input":[`+codexAdditionalTools+`,{"role":"user","content":"hi"}]}`)
	require.Equal(t, []string{"wait", "exec", "collaboration__spawn_agent"}, toolNames(chatReq))
}

func TestBuildChatRequest_ToolChoiceFindsNamespacedTool(t *testing.T) {
	chatReq := buildFromResponsesBody(t, NewSessionState(), `{"model":"gpt-6.3-astra","input":[`+codexAdditionalTools+`,{"role":"user","content":"hi"}],
		"tool_choice":{"type":"function","name":"spawn_agent"}}`)
	require.Equal(t, "collaboration__spawn_agent", chatReq.ToolChoice.Tool)
}

func TestBuildChatRequest_ConfigurationUpdateChangesEffort(t *testing.T) {
	chatReq := buildFromResponsesBody(t, NewSessionState(), `{"model":"gpt-6.3-astra","reasoning":{"effort":"low"},"input":[
		{"role":"user","content":"a"},
		{"type":"configuration_update","reasoning":{"effort":"high"}},
		{"type":"configuration_update","reasoning":{"effort":"xhigh"}},
		{"role":"user","content":"b"}]}`)
	require.Equal(t, "gpt-6-3-astra-xhigh", chatReq.ModelUID)
}

func TestCodexCompaction_RoundTrip(t *testing.T) {
	state := NewSessionState()
	head := codexAdditionalTools + `,{"role":"user","content":"fix the bug"}`
	normal := buildFromResponsesBody(t, state, `{"model":"gpt-6.3-astra","prompt_cache_key":"s","input":[`+head+`]}`)
	compact := buildFromResponsesBody(t, state, `{"model":"gpt-6.3-astra","prompt_cache_key":"s","input":[`+head+`,{"type":"compaction_trigger"}]}`)

	require.True(t, compact.Compaction)
	require.Equal(t, &ToolChoice{Mode: "none"}, compact.ToolChoice)
	require.Equal(t, compactionPrompt, compact.Prompts[len(compact.Prompts)-1].Turn.Text)
	// Everything before the trigger stays identical so the prompt cache still hits.
	require.Equal(t, normal.SystemPrompt, compact.SystemPrompt)
	require.Equal(t, normal.Tools, compact.Tools)
	require.Equal(t, normal.Prompts, compact.Prompts[:len(normal.Prompts)])

	reply := func(text string) []*httpclient.StreamEvent {
		return []*httpclient.StreamEvent{
			frameEvent(t, ChatFrame{Thinking: []byte("let me sum up")}),
			frameEvent(t, ChatFrame{Text: []byte(text)}),
			frameEvent(t, ChatFrame{ToolCalls: []ToolCallDelta{{ID: "c1", Name: "exec", Arguments: `{"input":"ls"}`}}}),
			endEvent(nil),
		}
	}
	opts := streamOptions{model: "gpt-6.3-astra", compaction: true}

	stream, err := responses.NewInboundTransformer().TransformStream(t.Context(), transformEventStream(opts, streams.SliceStream(reply("done A, next B"))))
	require.NoError(t, err)
	var item json.RawMessage
	completed := false
	for stream.Next() {
		data := string(stream.Current().Data)
		require.NotContains(t, data, "output_text")
		require.NotContains(t, data, "tool_call")
		var ev struct {
			Type string          `json:"type"`
			Item json.RawMessage `json:"item"`
		}
		if json.Unmarshal([]byte(data), &ev) != nil {
			continue
		}
		if ev.Type == "response.output_item.done" && strings.Contains(string(ev.Item), `"type":"compaction"`) {
			require.Nil(t, item, "exactly one compaction item")
			item = ev.Item
		}
		completed = completed || ev.Type == "response.completed"
	}
	require.NoError(t, stream.Err())
	require.True(t, completed)
	require.NotNil(t, item)

	// Codex sends the item back in place of the old history.
	next := buildFromResponsesBody(t, state, `{"model":"gpt-6.3-astra","input":[`+string(item)+`,{"role":"user","content":"go on"}]}`)
	require.Contains(t, next.Prompts[0].Turn.Text, "done A, next B")

	resp, _, err := aggregateEvents(opts, reply("done A, next B"))
	require.NoError(t, err)
	parts := resp.Choices[0].Message.Content.MultipleContent
	require.Len(t, parts, 1)
	summary, ok := DecodeCompaction(parts[0].Compact.EncryptedContent)
	require.True(t, ok)
	require.Equal(t, "done A, next B", summary)

	_, _, err = aggregateEvents(opts, reply("  "))
	var respErr *llm.ResponseError
	require.ErrorAs(t, err, &respErr, "an empty summary must not replace the history")
}
