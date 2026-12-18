// 职责: 验证 Devin 流式状态机（api_provider=87 严格防回落门禁、66 中断、lenient、swe-2.1 例外、UTF-8 拆分、JSON 检查、custom tool 与 content-policy 重试）。
// 关联文件:
//   llm/transformer/devin/stream.go
//   llm/transformer/devin/aggregate.go
//   llm/transformer/devin/outbound.go

package devin

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/auth"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/streams"
)

func frameEvent(t *testing.T, f ChatFrame) *httpclient.StreamEvent {
	t.Helper()
	b, err := json.Marshal(f)
	require.NoError(t, err)
	return &httpclient.StreamEvent{Type: eventTypeFrame, Data: b}
}

func endEvent(errObj *endStreamError) *httpclient.StreamEvent {
	if errObj == nil {
		return &httpclient.StreamEvent{Type: eventTypeEndStream, Data: []byte("{}")}
	}
	b, _ := json.Marshal(errObj)
	return &httpclient.StreamEvent{Type: eventTypeEndStream, Data: b}
}

func TestStream_StrictGateAbortsFallbackBeforeEmittingText(t *testing.T) {
	var events []*httpclient.StreamEvent
	// Text arrives BEFORE api_provider=66: strict mode must hold text and abort cleanly.
	events = append(events,
		frameEvent(t, ChatFrame{Text: []byte("secret-paid-by-devin")}),
		frameEvent(t, ChatFrame{Usage: []UsageRecord{{APIProvider: lo.ToPtr(ProviderDevinCredits)}}}),
		endEvent(nil),
	)

	var seenFallback *FallbackEvent
	st := transformEventStream(streamOptions{
		model:      "gpt-6.3-astra",
		accountKey: "acct-1",
		strict:     true,
		planBilled: true,
		cooldown:   20 * time.Minute,
		onFallback: func(ev FallbackEvent) {
			cp := ev
			seenFallback = &cp
		},
	}, streams.SliceStream(events))

	var emitted string
	for st.Next() {
		if c := st.Current(); c != nil && len(c.Choices) > 0 && c.Choices[0].Delta != nil {
			emitted += lo.FromPtr(c.Choices[0].Delta.Content.Content)
		}
	}
	require.Empty(t, emitted)
	require.NotNil(t, seenFallback)
	require.True(t, seenFallback.Aborted)
	require.Equal(t, ProviderDevinCredits, seenFallback.APIProvider)

	var respErr *llm.ResponseError
	require.ErrorAs(t, st.Err(), &respErr)
	require.Equal(t, http.StatusServiceUnavailable, respErr.StatusCode)
	require.Equal(t, FallbackErrorCode, respErr.Detail.Code)
}

func TestStream_StrictGateReleasesBufferedOnProvider87(t *testing.T) {
	events := []*httpclient.StreamEvent{
		frameEvent(t, ChatFrame{Text: []byte("hel")}),
		frameEvent(t, ChatFrame{
			Text:  []byte("lo"),
			Usage: []UsageRecord{{APIProvider: lo.ToPtr(ProviderChatGPTPlan), InputTokens: lo.ToPtr(uint64(100)), OutputTokens: lo.ToPtr(uint64(20)), CacheReadTokens: lo.ToPtr(uint64(40))}},
		}),
		endEvent(nil),
	}
	resp, _, err := aggregateEvents(streamOptions{
		model:      "gpt-6.3-astra",
		accountKey: "acct-1",
		strict:     true,
		planBilled: true,
	}, events)
	require.NoError(t, err)
	require.Equal(t, "hello", lo.FromPtr(resp.Choices[0].Message.Content.Content))
	require.Equal(t, int64(140), resp.Usage.PromptTokens)
	require.Equal(t, int64(40), resp.Usage.PromptTokensDetails.CachedTokens)
	require.Equal(t, int64(20), resp.Usage.CompletionTokens)
}

func TestStream_LenientAndSWEAllowCredits(t *testing.T) {
	events := []*httpclient.StreamEvent{
		frameEvent(t, ChatFrame{
			Text:  []byte("ok"),
			Usage: []UsageRecord{{APIProvider: lo.ToPtr(ProviderDevinCredits)}},
		}),
		endEvent(nil),
	}

	var fallbackCount int
	resp, _, err := aggregateEvents(streamOptions{
		model:      "gpt-6.3-astra",
		strict:     false,
		planBilled: true,
		onFallback: func(ev FallbackEvent) {
			require.False(t, ev.Aborted)
			fallbackCount++
		},
	}, events)
	require.NoError(t, err)
	require.Equal(t, "ok", lo.FromPtr(resp.Choices[0].Message.Content.Content))
	require.Equal(t, 1, fallbackCount)

	// swe-2.1 is not plan-billed, so no fallback event fires.
	fallbackCount = 0
	resp2, _, err := aggregateEvents(streamOptions{
		model:      "swe-2.1",
		strict:     true,
		planBilled: false,
		onFallback: func(_ FallbackEvent) { fallbackCount++ },
	}, events)
	require.NoError(t, err)
	require.Equal(t, "ok", lo.FromPtr(resp2.Choices[0].Message.Content.Content))
	require.Equal(t, 0, fallbackCount)
}

func TestStream_UTF8SplitJSONCheckAndCustomTool(t *testing.T) {
	// Split 3-byte UTF-8 rune "你" across two frames.
	runeBytes := []byte("你好")
	events := []*httpclient.StreamEvent{
		frameEvent(t, ChatFrame{Text: runeBytes[:2]}),
		frameEvent(t, ChatFrame{Text: runeBytes[2:]}),
		endEvent(nil),
	}
	resp, _, err := aggregateEvents(streamOptions{model: "swe-2.1"}, events)
	require.NoError(t, err)
	require.Equal(t, "你好", lo.FromPtr(resp.Choices[0].Message.Content.Content))

	// JSON fence stripping + required key check.
	jsonEvents := []*httpclient.StreamEvent{
		frameEvent(t, ChatFrame{Text: []byte("```json\n{\"ok\":true}\n```")}),
		endEvent(nil),
	}
	jResp, _, err := aggregateEvents(streamOptions{
		model:      "swe-2.1",
		jsonOutput: true,
		jsonCheck:  &JSONCheck{Object: true, Required: []string{"ok"}},
	}, jsonEvents)
	require.NoError(t, err)
	require.Equal(t, `{"ok":true}`, lo.FromPtr(jResp.Choices[0].Message.Content.Content))

	// Missing required key fails as protocol error.
	_, _, err = aggregateEvents(streamOptions{
		model:      "swe-2.1",
		jsonOutput: true,
		jsonCheck:  &JSONCheck{Object: true, Required: []string{"missing"}},
	}, jsonEvents)
	require.Error(t, err)

	// Custom tool unwraps {"input": "..."}.
	toolEvents := []*httpclient.StreamEvent{
		frameEvent(t, ChatFrame{ToolCalls: []ToolCallDelta{{ID: "c1", Name: "apply_patch", Arguments: `{"input":"*** Begin Patch"}`}}}),
		endEvent(nil),
	}
	tResp, _, err := aggregateEvents(streamOptions{
		model:  "swe-2.1",
		routes: map[string]ToolRouteKV{"apply_patch": {WireName: "apply_patch", Name: "apply_patch", Custom: true}},
	}, toolEvents)
	require.NoError(t, err)
	require.Len(t, tResp.Choices[0].Message.ToolCalls, 1)
	require.NotNil(t, tResp.Choices[0].Message.ToolCalls[0].ResponseCustomToolCall)
	require.Equal(t, "*** Begin Patch", tResp.Choices[0].Message.ToolCalls[0].ResponseCustomToolCall.Input)
}

type fakeDevinExecutor struct {
	calls int
	reqs  []*httpclient.Request
}

func (f *fakeDevinExecutor) Do(_ context.Context, _ *httpclient.Request) (*httpclient.Response, error) {
	return nil, nil
}

func (f *fakeDevinExecutor) DoStream(_ context.Context, req *httpclient.Request) (streams.Stream[*httpclient.StreamEvent], error) {
	f.calls++
	f.reqs = append(f.reqs, req)
	if f.calls == 1 {
		return streams.SliceStream([]*httpclient.StreamEvent{
			endEvent(&endStreamError{Code: "permission_denied", Message: "blocked by our content policy"}),
		}), nil
	}
	return streams.SliceStream([]*httpclient.StreamEvent{
		frameEvent(&testing.T{}, ChatFrame{
			Text:  []byte("retried ok"),
			Usage: []UsageRecord{{APIProvider: lo.ToPtr(ProviderChatGPTPlan)}},
		}),
		endEvent(nil),
	}), nil
}

func TestExecutor_ContentPolicyRetriesWithSystemInUser(t *testing.T) {
	state := NewSessionState()
	tr, err := NewOutboundTransformerWithConfig(&Config{
		APIKeyProvider: auth.NewStaticKeyProvider("devin-session-token$abc"),
		SessionState:   state,
	})
	require.NoError(t, err)
	devinTr := tr.(*OutboundTransformer)
	req, err := devinTr.TransformRequest(context.Background(), &llm.Request{
		Model: "gpt-6.3-astra",
		Messages: []llm.Message{
			{Role: "system", Content: llm.MessageContent{Content: lo.ToPtr("SYSTEM RULES")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hello")}},
		},
	})
	require.NoError(t, err)
	require.Equal(t, "Basic devin-session-token$abc-devin-session-token$abc", req.Headers.Get("Authorization"))

	fake := &fakeDevinExecutor{}
	exec := devinTr.CustomizeExecutor(fake)
	resp, err := exec.Do(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, 2, fake.calls)
	require.Contains(t, string(resp.Body), "retried ok")
	// Verify wire frame starts with uncompressed Connect header and encodes "." system prompt on retry.
	require.Equal(t, byte(0), fake.reqs[1].Body[0])
	retryProto := fake.reqs[1].Body[5:]
	require.Equal(t, ".", string(findBytesField(retryProto, 2)))
	// Verify policyKey was remembered so future turns move system immediately.
	var cr ChatRequest
	require.NoError(t, json.Unmarshal(req.Body, &cr))
	require.True(t, state.SystemInUser(cr.PolicyKey))

	// Smoke-check Connect reader EOF on empty buffer.
	_, eofErr := readConnectFrame(io.NopCloser(bytes.NewReader(nil)))
	require.ErrorIs(t, eofErr, io.EOF)
}
