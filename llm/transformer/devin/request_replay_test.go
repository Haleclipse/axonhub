// 职责: 验证回放历史时推理归到所属的工具调用，以及工具调用没有结果时 developer 消息不丢。
// 关联文件:
//   llm/transformer/devin/request.go

package devin

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/transformer/openai/responses"
)

func buildFromResponses(t *testing.T, items ...string) []WirePrompt {
	t.Helper()
	llmReq, err := responses.NewInboundTransformer().TransformRequest(t.Context(), &httpclient.Request{
		Method:  http.MethodPost,
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(`{"model":"gpt-6.3-astra","input":[` + strings.Join(items, ",") + `]}`),
	})
	require.NoError(t, err)
	chatReq, err := buildChatRequest(llmReq, "acct", NewSessionState())
	require.NoError(t, err)
	return chatReq.Prompts
}

func TestBuildChatRequest_ReasoningStaysWithItsToolCalls(t *testing.T) {
	reasoning := func(sig string) string {
		enc, err := json.Marshal(EncodeReasoning(ReasoningPayload{
			Thinking: sig, Signature: []byte(sig), Origin: reasoningOrigin("acct", "gpt-6.3-astra"),
		}))
		require.NoError(t, err)
		return `{"type":"reasoning","summary":[],"encrypted_content":` + string(enc) + `}`
	}
	call := func(id string) string {
		return `{"type":"function_call","call_id":"` + id + `","name":"sh","arguments":"{}"}`
	}
	output := func(id string) string {
		return `{"type":"function_call_output","call_id":"` + id + `","output":"ok"}`
	}
	user := `{"role":"user","content":"hi"}`
	text := `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}`

	// The order this channel emits: tool calls first, the reasoning item last.
	prompts := buildFromResponses(t, user,
		call("c1"), reasoning("r1"), output("c1"),
		call("c2"), call("c3"), reasoning("r2"), output("c2"), output("c3"),
		text, reasoning("r3"), user,
	)
	var got []string
	for _, p := range prompts {
		if p.Turn.Source != 2 {
			continue
		}
		ids := make([]string, len(p.Turn.ToolCalls))
		for i, tc := range p.Turn.ToolCalls {
			ids[i] = tc.ID
		}
		got = append(got, strings.Join(ids, "+")+"|"+p.Turn.Text+"|"+string(p.Turn.Signature))
	}
	require.Equal(t, []string{"c1||r1", "c2+c3||r2", "|done|r3"}, got)

	// OpenAI's own order keeps working.
	prompts = buildFromResponses(t, user, reasoning("r1"), call("c1"), output("c1"), reasoning("r2"), call("c2"), output("c2"))
	require.Equal(t, "r1", string(prompts[1].Turn.Signature))
	require.Equal(t, "r2", string(prompts[3].Turn.Signature))
}

func TestBuildChatRequest_DeveloperMessageSurvivesUnansweredCall(t *testing.T) {
	prompts := buildFromResponses(t,
		`{"role":"user","content":"a"}`,
		`{"type":"function_call","call_id":"c1","name":"sh","arguments":"{}"}`,
		`{"role":"developer","content":"new rule"}`,
		`{"role":"user","content":"b"}`,
	)
	require.Len(t, prompts, 4)
	require.Equal(t, "new rule", prompts[2].Turn.Text)
	require.Equal(t, "b", prompts[3].Turn.Text)
}
