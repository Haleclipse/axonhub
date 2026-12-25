// 职责: 通过本地 threadActor 和 Responses SSE 验证工具输入的完整性、顺序和失败边界。
// 关联文件:
//   llm/transformer/amp/session.go
//   llm/transformer/amp/turn_tools.go
//   llm/transformer/amp/outbound.go
//   llm/transformer/openai/responses/inbound_stream.go

package amp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/oauth"
	"github.com/looplj/axonhub/llm/streams"
	"github.com/looplj/axonhub/llm/transformer/openai/responses"
)

// Send the recorded event shapes after the client has submitted a turn. Leave
// the socket open for real lease expiry unless the case requests a disconnect.
func toolTurnStream(t *testing.T, frames []string, disconnect bool) streams.Stream[*httpclient.StreamEvent] {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/thread-actors" {
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: "T-tools", WSToken: "test"})
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var rpc struct{ ID, Method string }
			if json.Unmarshal(data, &rpc) != nil {
				continue
			}
			reply := mustJSON(map[string]any{"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]bool{"ok": true}})
			if conn.Write(ctx, websocket.MessageText, reply) != nil {
				return
			}
			if rpc.Method == "client_append_user_msg" {
				for _, frame := range frames {
					if conn.Write(ctx, websocket.MessageText, []byte(frame)) != nil {
						return
					}
				}
				if disconnect {
					return
				}
			}
		}
	}))
	t.Cleanup(srv.Close)
	provider, err := NewTokenProvider(TokenProviderParams{
		BaseURL: srv.URL, Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"}, StaticKey: true,
	})
	require.NoError(t, err)
	pool := NewThreadPool()
	t.Cleanup(pool.Close)
	out, err := NewOutboundTransformerWithConfig(&Config{BaseURL: srv.URL, TokenProvider: provider, ThreadPool: pool})
	require.NoError(t, err)
	req, err := out.TransformRequest(ctx, &llm.Request{
		Model: "openai/gpt-6.3-astra", Stream: lo.ToPtr(true),
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("run")}}},
		Tools: []llm.Tool{
			{Type: "function", Function: llm.Function{Name: "eval"}},
			{Type: "function", Function: llm.Function{Name: "read"}},
		},
	})
	require.NoError(t, err)
	raw, err := out.CustomizeExecutor(httpclient.NewHttpClient()).DoStream(ctx, req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = raw.Close() })
	chunks, err := out.TransformStream(ctx, req, raw)
	require.NoError(t, err)
	sse, err := responses.NewInboundTransformer().TransformStream(ctx, chunks)
	require.NoError(t, err)
	return sse
}

func TestToolTurnResponses(t *testing.T) {
	const (
		partial     = `{"type":"delta","blocks":[{"type":"tool_use","id":"TU-a","name":"eval","inputPartialJSONDelta":{"json":"{\"code\":\"print("}}]}`
		validPrefix = `{"type":"delta","blocks":[{"type":"tool_use","id":"TU-a","name":"eval","inputPartialJSON":{"json":"{\"code\":\"short\"}"}}]}`
		noInput     = `{"type":"delta","blocks":[{"type":"tool_use","complete":true,"input":null}]}`
		complete    = `{"type":"delta","blocks":[{"type":"tool_use","id":"TU-a","name":"eval","complete":true,"input":{"code":"print(1)"}}]}`
		generating  = `{"type":"message_updated","message":{"role":"assistant","state":{"type":"generating"},"content":[{"type":"tool_use","id":"TU-a","name":"eval","input":{"code":"short"}}]}}`
		final       = `{"type":"message_updated","message":{"role":"assistant","state":{"type":"complete"},"content":[{"type":"tool_use","id":"TU-a","name":"eval","input":{"code":"print(2)"}}]}}`
		lease       = `{"type":"tool_lease","toolCallId":"TU-a","toolName":"eval"}`
		withArgs    = `{"type":"tool_lease","toolCallId":"TU-a","toolName":"eval","args":{"code":"print(3)"}}`
		other       = `{"type":"delta","blockIndex":1,"blocks":[{"type":"tool_use","id":"TU-b","name":"read"}]}`
		otherLease  = `{"type":"tool_lease","toolCallId":"TU-b","toolName":"read","args":{"path":"a.go"}}`
		idle        = `{"type":"agent_state","state":"idle"}`
	)
	for _, tc := range []struct {
		name       string
		frames     []string
		disconnect bool
		want       []string
		failure    string
	}{
		{name: "missing input waits for authoritative update", frames: []string{partial, noInput, lease, generating, final}, want: []string{`{"code":"print(2)"}`}},
		{name: "lease recovers dropped final message", frames: []string{partial, withArgs}, want: []string{`{"code":"print(3)"}`}},
		{name: "final wins over block and lease", frames: []string{complete, withArgs, final}, want: []string{`{"code":"print(2)"}`}},
		{name: "complete block without message", frames: []string{partial, complete, lease}, want: []string{`{"code":"print(1)"}`}},
		{name: "explicit empty object", frames: []string{partial, `{"type":"tool_lease","toolCallId":"TU-a","args":{}}`}, want: []string{`{}`}},
		{name: "reversed leases and repeated final", frames: []string{partial, other, otherLease, final, final, lease}, want: []string{`{"code":"print(2)"}`, `{"path":"a.go"}`}},
		{name: "timeout with truncated argument", frames: []string{partial, lease}, failure: "without a complete"},
		{name: "valid JSON prefix is not final", frames: []string{validPrefix, noInput, lease}, failure: "without a complete"},
		{name: "wrong lease cannot supply missing input", frames: []string{partial, otherLease}, failure: "without a complete"},
		{name: "mismatched tool name", frames: []string{partial, `{"type":"tool_lease","toolCallId":"TU-a","toolName":"read","args":{}}`}, failure: "without a complete"},
		{name: "socket closes during generation", frames: []string{partial}, disconnect: true, failure: "session closed"},
		{name: "cancelled", frames: []string{partial, `{"type":"cancelled"}`}, failure: "cancelled"},
		{name: "aborted", frames: []string{partial, `{"type":"delta","state":"aborted"}`}, failure: "cancelled"},
		{name: "one incomplete sibling invalidates entire group", frames: []string{complete, other, final, idle}, failure: "without a complete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, frame := range tc.frames {
				require.True(t, json.Valid([]byte(frame)), frame)
			}
			sse := toolTurnStream(t, tc.frames, tc.disconnect)
			var opened, done, items, deltas []string
			var failure string
			completed := false
			for sse.Next() {
				ev := sse.Current()
				var data struct {
					Delta, Arguments, Message string
					Item                      struct {
						CallID    string `json:"call_id"`
						Arguments string
					}
				}
				require.NoError(t, json.Unmarshal(ev.Data, &data))
				switch ev.Type {
				case "response.output_item.added":
					opened = append(opened, data.Item.CallID)
				case "response.function_call_arguments.delta":
					deltas = append(deltas, data.Delta)
				case "response.function_call_arguments.done":
					done = append(done, data.Arguments)
				case "response.output_item.done":
					items = append(items, data.Item.Arguments)
				case "response.completed":
					completed = true
				case "error":
					failure = data.Message
				}
			}
			require.NoError(t, sse.Err())
			require.Equal(t, tc.failure == "", completed)
			if tc.failure != "" {
				require.Contains(t, failure, tc.failure)
				require.Empty(t, opened)
			} else {
				require.Empty(t, failure)
				require.Equal(t, []string{"TU-a", "TU-b"}[:len(tc.want)], opened)
			}
			require.Equal(t, tc.want, done)
			require.Equal(t, tc.want, items)
			require.Equal(t, strings.Join(tc.want, ""), strings.Join(deltas, ""))
		})
	}
}
