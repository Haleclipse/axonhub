// 职责: 用假的上游服务器走真实 HTTP 与 Connect 帧，验证一段 Codex 对话（调用工具、放回结果、压缩、继续）。
// 关联文件:
//   llm/transformer/devin/outbound.go
//   llm/transformer/devin/codex_items.go
//   llm/pipeline/pipeline.go

package devin

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/llm/auth"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/pipeline"
	"github.com/looplj/axonhub/llm/transformer/openai/responses"
)

// TestCodexSession_ThroughPipeline drives a Codex conversation over HTTP and the real wire
// format: tools in additional_tools, a streamed apply_patch-style call, its result, compaction.
func TestCodexSession_ThroughPipeline(t *testing.T) {
	const wrapped = `{"input":"line one\nline two\nline three"}`
	firstDeltaSeen := make(chan struct{})
	var bodies [][]byte

	usage := appendBytesField(nil, 7, appendVarintField(nil, 6, ProviderChatGPTPlan))
	toolCall := func(id, name, args string) []byte {
		call := appendStringField(nil, 1, id)
		call = appendStringField(call, 2, name)
		return appendBytesField(nil, 6, appendStringField(call, 3, args))
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		bodies = append(bodies, body)
		send := func(payload []byte) {
			_, _ = w.Write(encodeConnectFrame(payload))
			_ = http.NewResponseController(w).Flush()
		}
		w.Header().Set("Content-Type", "application/connect+proto")
		send(usage)
		switch len(bodies) {
		case 1:
			send(toolCall("c1", "exec", wrapped[:20]))
			// The rest of the call is held back until the client has seen the beginning.
			select {
			case <-firstDeltaSeen:
			case <-time.After(5 * time.Second):
			}
			send(toolCall("c1", "", wrapped[20:]))
			send(appendStringField(nil, 10, "SIGNATURE-1"))
		case 2:
			send(appendStringField(nil, 3, "all done"))
			send(appendStringField(nil, 10, "SIGNATURE-2"))
		case 3:
			send(appendStringField(nil, 3, "summary: patched the file"))
		default:
			send(appendStringField(nil, 3, "ok"))
		}
		_, _ = w.Write([]byte{connectFlagEndStream, 0, 0, 0, 2, '{', '}'})
	}))
	defer srv.Close()

	outbound, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:        srv.URL,
		FallbackMode:   FallbackModeStrict,
		APIKeyProvider: auth.NewStaticKeyProvider("test-token"),
	})
	require.NoError(t, err)
	factory := pipeline.NewFactory(httpclient.NewHttpClient())

	history := []string{codexAdditionalTools, `{"role":"user","content":"patch the file"}`}
	run := func(extra ...string) (items []string, deltas string) {
		t.Helper()
		history = append(history, extra...)
		body := `{"model":"gpt-6.3-astra","stream":true,"prompt_cache_key":"s1","input":[` + strings.Join(history, ",") + `]}`
		p := factory.Pipeline(responses.NewInboundTransformer(), outbound, pipeline.WithRetry(1, 1, time.Millisecond))
		result, err := p.Process(t.Context(), &httpclient.Request{
			Method:  http.MethodPost,
			Path:    "/v1/responses",
			Headers: http.Header{"Content-Type": []string{"application/json"}},
			Body:    []byte(body),
		})
		require.NoError(t, err)
		defer func() { _ = result.EventStream.Close() }()
		completed := false
		for result.EventStream.Next() {
			var ev struct {
				Type  string          `json:"type"`
				Delta string          `json:"delta"`
				Item  json.RawMessage `json:"item"`
			}
			if json.Unmarshal(result.EventStream.Current().Data, &ev) != nil {
				continue
			}
			switch ev.Type {
			case "response.custom_tool_call_input.delta":
				if deltas == "" {
					require.Less(t, len(ev.Delta), len("line one\nline two\nline three"))
					close(firstDeltaSeen)
				}
				deltas += ev.Delta
			case "response.output_item.done":
				items = append(items, string(ev.Item))
			case "response.completed":
				completed = true
			}
		}
		require.NoError(t, result.EventStream.Err())
		require.True(t, completed)
		return items, deltas
	}

	items, deltas := run()
	require.Equal(t, "line one\nline two\nline three", deltas)
	require.Contains(t, strings.Join(items, "\n"), `"input":"line one\nline two\nline three"`)

	items, _ = run(append(items, `{"type":"custom_tool_call_output","call_id":"c1","output":"TOOL-RESULT-1"}`)...)
	// The signature must travel in the assistant turn of the call, before its result.
	sig, res := bytes.Index(bodies[1], []byte("SIGNATURE-1")), bytes.Index(bodies[1], []byte("TOOL-RESULT-1"))
	require.Positive(t, sig)
	require.Greater(t, res, sig)

	items, _ = run(append(items, `{"type":"compaction_trigger"}`)...)
	require.Len(t, items, 1)
	require.Contains(t, items[0], `"type":"compaction"`)
	require.Contains(t, string(bodies[2]), "CONTEXT CHECKPOINT COMPACTION")

	history = []string{codexAdditionalTools}
	_, _ = run(items[0], `{"role":"user","content":"continue"}`)
	require.Contains(t, string(bodies[3]), "summary: patched the file")
	require.Len(t, bodies, 4, "no hidden retries")
}
