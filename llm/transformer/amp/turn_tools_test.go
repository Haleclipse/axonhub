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
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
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

type toolTurnCase struct {
	name        string
	frames      []string
	afterAck    []string
	progress    string
	beforeReply []string
	rejectAck   bool
	disconnect  bool
	want        []string
	wantIDs     []string
	wantText    string
	wantAcks    int32
	failure     string
}

type toolTurnRun struct {
	sse    streams.Stream[*httpclient.StreamEvent]
	raw    *ampChannelStream
	pool   *ThreadPool
	acks   atomic.Int32
	closed chan struct{}
}

// Drive real WebSocket requests and the Responses adapter. Delayed frames are
// synchronized on the first ACK, not on the time the server starts listening.
func toolTurnStream(t *testing.T, tc toolTurnCase) *toolTurnRun {
	t.Helper()
	run := &toolTurnRun{closed: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), generationSilence+10*time.Second)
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
		defer close(run.closed)
		defer conn.CloseNow()
		writeFrames := func(frames []string) bool {
			for _, frame := range frames {
				if conn.Write(ctx, websocket.MessageText, []byte(frame)) != nil {
					return false
				}
			}
			return true
		}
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
			firstAck := rpc.Method == "executor_tool_lease_ack" && run.acks.Add(1) == 1
			if firstAck && tc.rejectAck {
				reply = mustJSON(map[string]any{"jsonrpc": "2.0", "id": rpc.ID, "error": map[string]any{"code": -1, "message": "lease rejected"}})
			}
			if firstAck && len(tc.beforeReply) > 0 {
				// Block WaitTurn inside the ACK RPC until both its deadline and
				// the final event are ready. The reader queues frames before the reply.
				time.Sleep(leaseWait + 100*time.Millisecond)
				if !writeFrames(tc.beforeReply) {
					return
				}
			}
			if conn.Write(ctx, websocket.MessageText, reply) != nil {
				return
			}
			if rpc.Method == "client_append_user_msg" && (!writeFrames(tc.frames) || tc.disconnect) {
				return
			}
			if firstAck && len(tc.afterAck) > 0 {
				if tc.progress != "" {
					// The turn outlasts the silence timeout, but each gap is shorter.
					time.Sleep(10 * time.Second)
					if !writeFrames([]string{tc.progress}) {
						return
					}
					time.Sleep(6 * time.Second)
				} else {
					time.Sleep(5 * time.Second)
				}
				if !writeFrames(tc.afterAck) {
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
	run.sse, run.raw, run.pool = sse, raw.(*ampChannelStream), pool
	return run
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
		both        = `{"type":"message_added","message":{"role":"assistant","state":{"type":"complete"},"content":[{"type":"tool_use","id":"TU-a","name":"eval","input":{"code":"print(2)"}},{"type":"tool_use","id":"TU-b","name":"read"}]}}`
		revoked     = `{"type":"executor_tool_lease_revoked","toolCallId":"TU-a","reason":"reassigned"}`
		text        = `{"type":"message_added","message":{"role":"assistant","state":{"type":"complete","stopReason":"end_turn"},"content":[{"type":"text","text":"no tool needed"}]}}`
	)
	for _, tc := range []toolTurnCase{
		{name: "missing input waits for authoritative update", frames: []string{partial, noInput, lease, generating, final}, want: []string{`{"code":"print(2)"}`}},
		{name: "lease recovers dropped final message", frames: []string{partial, withArgs}, want: []string{`{"code":"print(3)"}`}},
		{name: "final wins over block and lease", frames: []string{complete, withArgs, final}, want: []string{`{"code":"print(2)"}`}},
		{name: "complete block without message", frames: []string{partial, complete, lease}, want: []string{`{"code":"print(1)"}`}},
		{name: "explicit empty object", frames: []string{partial, `{"type":"tool_lease","toolCallId":"TU-a","args":{}}`}, want: []string{`{}`}},
		{name: "reversed leases and repeated final", frames: []string{partial, other, otherLease, both, both, lease}, want: []string{`{"code":"print(2)"}`, `{"path":"a.go"}`}},
		{name: "timeout with truncated argument", frames: []string{partial, lease}, failure: "without a complete"},
		{name: "valid JSON prefix is not final", frames: []string{validPrefix, noInput, lease}, failure: "without a complete"},
		{name: "wrong lease cannot supply missing input", frames: []string{partial, otherLease}, failure: "without a complete"},
		{name: "mismatched tool name", frames: []string{partial, `{"type":"tool_lease","toolCallId":"TU-a","toolName":"read","args":{}}`}, failure: "without a complete"},
		{name: "socket closes during generation", frames: []string{partial}, disconnect: true, failure: "session closed"},
		{name: "cancelled", frames: []string{partial, `{"type":"cancelled"}`}, failure: "cancelled"},
		{name: "aborted", frames: []string{partial, `{"type":"delta","state":"aborted"}`}, failure: "cancelled"},
		{name: "one incomplete sibling invalidates entire group", frames: []string{complete, other, both, idle}, failure: "without a complete"},
		{name: "early lease while sibling is generating", frames: []string{complete, other, lease}, progress: `{"type":"delta","state":"generating","blockIndex":1,"blocks":[{"type":"tool_use","id":"TU-b","complete":false,"inputPartialJSONDelta":{"json":"{\"path\":"}}]}`, afterAck: []string{otherLease, both}, want: []string{`{"code":"print(2)"}`, `{"path":"a.go"}`}},
		{name: "orphan lease prevents silent partial group", frames: []string{complete, lease, otherLease, idle}, failure: "without a complete tool identity"},
		{name: "generation error cannot deliver prior input", frames: []string{complete, lease, `{"type":"delta","state":"error"}`}, failure: "generation failed"},
		{name: "terminal wait retains full input without lease", frames: []string{final}, want: []string{`{"code":"print(2)"}`}},
		{name: "snapshot inherits same ID completed input", frames: []string{complete, `{"type":"message_updated","message":{"role":"assistant","state":{"type":"complete"},"content":[{"type":"tool_use","id":"TU-a","name":"eval"}]}}`, lease}, want: []string{`{"code":"print(1)"}`}},
		{name: "sibling introduced after short deadline", frames: []string{complete, lease}, afterAck: []string{other, both, otherLease}, want: []string{`{"code":"print(2)"}`, `{"path":"a.go"}`}},
		{name: "queued final beats deadline during ACK", frames: []string{partial, `{"type":"delta","state":"tool_use"}`, lease}, beforeReply: []string{final}, want: []string{`{"code":"print(2)"}`}},
		{name: "queued revocation beats ready group", frames: []string{final, lease, revoked}, failure: "reassigned"},
		{name: "lease revoked before final", frames: []string{partial, withArgs, revoked, final}, failure: "lease revoked"},
		{name: "unrelated revocation", frames: []string{other, revoked, otherLease, `{"type":"message_added","message":{"role":"assistant","state":{"type":"complete"},"content":[{"type":"tool_use","id":"TU-b","name":"read"}]}}`}, wantIDs: []string{"TU-b"}, want: []string{`{"path":"a.go"}`}},
		{name: "ACK rejected", frames: []string{final, withArgs}, rejectAck: true, failure: "lease rejected"},
		{name: "duplicate leases re-acked once per event", frames: []string{partial, withArgs, lease, final}, wantAcks: 2, want: []string{`{"code":"print(2)"}`}},
		{name: "final supplies missing preview ID", frames: []string{`{"type":"delta","blocks":[{"type":"tool_use","name":"eval"}]}`, final, lease}, want: []string{`{"code":"print(2)"}`}},
		{name: "final still missing ID", frames: []string{complete, `{"type":"message_added","message":{"role":"assistant","state":{"type":"complete"},"content":[{"type":"tool_use","name":"eval","input":{}}]}}`}, failure: "no ID"},
		{name: "snapshot drops leased sibling", frames: []string{partial, other, otherLease, final, lease}, want: []string{`{"code":"print(2)"}`}},
		{name: "snapshot replaces all tools with text", frames: []string{complete, withArgs, text}, wantText: "no tool needed"},
		{name: "final order overrides preview order", frames: []string{partial, other, otherLease, lease, `{"type":"message_updated","message":{"role":"assistant","state":{"type":"complete"},"content":[{"type":"tool_use","id":"TU-b","name":"read"},{"type":"tool_use","id":"TU-a","name":"eval","input":{}}]}}`}, wantIDs: []string{"TU-b", "TU-a"}, want: []string{`{"path":"a.go"}`, `{}`}},
		{name: "late preview cannot restore removed sibling", frames: []string{other, final, other, otherLease, lease}, want: []string{`{"code":"print(2)"}`}},
		{name: "stateless addition is not terminal", frames: []string{partial, lease, `{"type":"message_added","message":{"role":"assistant","content":[{"type":"tool_use","id":"TU-a","name":"eval","input":{"code":"draft"}}]}}`, final}, want: []string{`{"code":"print(2)"}`}},
		{name: "wrong message snapshot ignored", frames: []string{`{"type":"delta","messageId":"M-current","blocks":[{"type":"tool_use","id":"TU-a","name":"eval"}]}`, `{"type":"message_updated","message":{"messageId":"M-old","role":"assistant","state":{"type":"complete"},"content":[]}}`, final, lease}, want: []string{`{"code":"print(2)"}`}},
		{name: "early lease for wrong message cannot recover input", frames: []string{`{"type":"tool_lease","messageId":"M-old","toolCallId":"TU-a","toolName":"eval","args":{}}`, `{"type":"message_added","message":{"messageId":"M-new","role":"assistant","state":{"type":"complete"},"content":[{"type":"tool_use","id":"TU-a","name":"eval"}]}}`, idle}, failure: "without a complete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, frames := range [][]string{tc.frames, tc.beforeReply, tc.afterAck} {
				for _, frame := range frames {
					require.True(t, json.Valid([]byte(frame)), frame)
				}
			}
			if tc.progress != "" {
				require.True(t, json.Valid([]byte(tc.progress)), tc.progress)
			}
			run := toolTurnStream(t, tc)
			sse := run.sse
			var opened, done, items, deltas []string
			var output strings.Builder
			var failure string
			completed := false
			for sse.Next() {
				ev := sse.Current()
				var data struct {
					Delta, Arguments, Message string
					Item                      struct {
						CallID    string `json:"call_id"`
						Arguments string
						Type      string
					}
				}
				require.NoError(t, json.Unmarshal(ev.Data, &data))
				switch ev.Type {
				case "response.output_text.delta":
					output.WriteString(data.Delta)
				case "response.output_item.added":
					if data.Item.Type == "function_call" {
						opened = append(opened, data.Item.CallID)
					}
				case "response.function_call_arguments.delta":
					deltas = append(deltas, data.Delta)
				case "response.function_call_arguments.done":
					done = append(done, data.Arguments)
				case "response.output_item.done":
					if data.Item.Type == "function_call" {
						items = append(items, data.Item.Arguments)
					}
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
				if tc.wantIDs == nil && len(tc.want) > 0 {
					tc.wantIDs = []string{"TU-a", "TU-b"}[:len(tc.want)]
				}
				require.Equal(t, tc.wantIDs, opened)
			}
			if tc.wantAcks > 0 {
				require.Equal(t, tc.wantAcks, run.acks.Load())
			}
			require.Equal(t, tc.wantText, output.String())
			require.Equal(t, tc.want, done)
			require.Equal(t, tc.want, items)
			require.Equal(t, strings.Join(tc.want, ""), strings.Join(deltas, ""))
		})
	}
}

func TestToolTurnCancellation(t *testing.T) {
	t.Run("cancel in first callback", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var tools turnTools
		tools.observe("a", "eval", json.RawMessage(`{}`))
		tools.observe("b", "read", json.RawMessage(`{}`))
		var emitted []string
		calls, err := tools.commit(ctx, &StreamCallbacks{OnToolCallDelta: func(_ int, id, _, _ string) {
			emitted = append(emitted, id)
			cancel()
		}})
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, calls)
		require.Equal(t, []string{"a"}, emitted)
	})

	for _, count := range []int{2, 256} {
		t.Run(fmt.Sprintf("consumer closes after one of %d calls", count), func(t *testing.T) {
			content := make([]ContentBlock, count)
			for i := range content {
				content[i] = ContentBlock{Type: "tool_use", ID: fmt.Sprintf("TU-%d", i), Name: "read", Input: json.RawMessage(`{"path":"test"}`)}
			}
			final := `{"type":"message_added","message":{"role":"assistant","state":{"type":"complete"},"content":` + string(mustJSON(content)) + `}}`
			run := toolTurnStream(t, toolTurnCase{frames: []string{final, `{"type":"agent_state","state":"idle"}`}})
			require.True(t, run.raw.Next())
			require.Equal(t, ampEventMeta, run.raw.Current().Type)
			require.True(t, run.raw.Next())
			require.Equal(t, ampEventToolCall, run.raw.Current().Type)
			if count > cap(run.raw.ch) {
				require.Eventually(t, func() bool { return len(run.raw.ch) == cap(run.raw.ch) }, time.Second, time.Millisecond)
			}
			require.NoError(t, run.raw.Close())
			select {
			case <-run.closed:
			case <-time.After(2 * time.Second):
				t.Fatal("actor connection still live after consumer closed")
			}
			run.pool.mu.Lock()
			defer run.pool.mu.Unlock()
			require.Empty(t, run.pool.entries)
			require.Empty(t, run.pool.byToolID)
		})
	}
}

func TestToolTurnReplayedPreview(t *testing.T) {
	s := &ThreadSession{eventsCh: make(chan ServerEvent, 2)}
	s.eventsCh <- ServerEvent{Type: "delta", Raw: json.RawMessage(`{"messageId":"M-old","blocks":[{"type":"tool_use","id":"TU-old","name":"eval","complete":true,"input":{}}]}`)}
	s.eventsCh <- ServerEvent{Type: "message_added", Raw: json.RawMessage(`{"message":{"role":"assistant","messageId":"M-current","state":{"type":"complete"},"content":[{"type":"text","text":"current answer"}]}}`)}
	close(s.eventsCh)
	res, err := s.WaitTurn(t.Context(), &StreamCallbacks{IgnoreToolIDs: map[string]struct{}{"TU-old": {}}})
	require.NoError(t, err)
	require.Equal(t, "M-current", res.MessageID)
	require.Equal(t, "current answer", res.Text)
	require.Empty(t, res.ToolCalls)
}

func TestToolTurnPooledRevocation(t *testing.T) {
	for _, reason := range []string{"executor_disconnected", "reassigned", "user_canceled"} {
		s := &ThreadSession{eventsCh: make(chan ServerEvent, 1)}
		s.eventsCh <- ServerEvent{Type: "executor_tool_lease_revoked", Raw: mustJSON(leaseRevocation{ToolCallID: "a", Reason: reason})}
		err := s.DrainStaleEvents(t.Context(), map[string]struct{}{"a": {}})
		require.ErrorIs(t, err, errLeaseRevoked)
		require.ErrorContains(t, err, reason)
	}
}

func TestToolTurnInputValidation(t *testing.T) {
	var tools turnTools
	tools.observe("a", "eval", json.RawMessage(`  {"code":"complete"} `))
	for _, bad := range []string{`{`, `{"code":`, `null`, `[]`, `"{}"`} {
		tools.observe("a", "eval", json.RawMessage(bad))
	}
	calls, err := tools.commit(t.Context(), nil)
	require.NoError(t, err)
	require.Len(t, calls, 1)
	require.JSONEq(t, `{"code":"complete"}`, calls[0].Args)
}
