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
	"net/http/httptest"
	"strings"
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

func TestStream_ContentFilterModelIDNamespaceAndToolArgs(t *testing.T) {
	// stop_reason == 11 -> content_filter; response Model must remain public ID.
	events := []*httpclient.StreamEvent{
		frameEvent(t, ChatFrame{
			Text:       []byte("blocked"),
			StopReason: lo.ToPtr(uint64(11)),
			Usage:      []UsageRecord{{ModelUID: "gpt-6-3-astra-high", APIProvider: lo.ToPtr(ProviderChatGPTPlan)}},
		}),
		endEvent(nil),
	}
	resp, _, err := aggregateEvents(streamOptions{
		model:      "gpt-6.3-astra",
		strict:     true,
		planBilled: true,
	}, events)
	require.NoError(t, err)
	require.Equal(t, "gpt-6.3-astra", resp.Model)
	require.Equal(t, "content_filter", lo.FromPtr(resp.Choices[0].FinishReason))

	// Non-default namespace emits flat ns__name + Namespace; empty args emit "{}"; leading spaces trimmed; JSON heldText flushes before tool call.
	toolEvents := []*httpclient.StreamEvent{
		frameEvent(t, ChatFrame{Text: []byte(`{"note":"before tool"}`)}),
		frameEvent(t, ChatFrame{ToolCalls: []ToolCallDelta{
			{ID: "tc1", Name: "browser__open", Arguments: "   {\"url\":\"https://a\"}"},
			{ID: "tc2", Name: "ping", Arguments: ""},
		}}),
		endEvent(nil),
	}
	tResp, _, err := aggregateEvents(streamOptions{
		model:      "swe-2.1",
		jsonOutput: true,
		routes: map[string]ToolRouteKV{
			"browser__open": {WireName: "browser__open", Name: "open", Namespace: "browser"},
			"ping":          {WireName: "ping", Name: "ping"},
		},
	}, toolEvents)
	require.NoError(t, err)
	require.Equal(t, `{"note":"before tool"}`, lo.FromPtr(tResp.Choices[0].Message.Content.Content))
	require.Len(t, tResp.Choices[0].Message.ToolCalls, 2)
	require.Equal(t, "browser__open", tResp.Choices[0].Message.ToolCalls[0].Function.Name)
	require.Equal(t, "browser", tResp.Choices[0].Message.ToolCalls[0].Function.Namespace)
	require.Equal(t, `{"url":"https://a"}`, tResp.Choices[0].Message.ToolCalls[0].Function.Arguments)
	require.Equal(t, "ping", tResp.Choices[0].Message.ToolCalls[1].Function.Name)
	require.Equal(t, "{}", tResp.Choices[0].Message.ToolCalls[1].Function.Arguments)

	// Custom tool unwrap parity.
	require.Equal(t, "", unwrapCustomInput("{}"))
	require.Equal(t, "42", unwrapCustomInput(`{"input":42}`))
	require.Equal(t, "plain", unwrapCustomInput(`"plain"`))
	require.Equal(t, "hello", unwrapCustomInput(`{"input":"hello"}`))
}

func TestExecutor_DoStreamContentPolicyRetryAndIsPaused(t *testing.T) {
	state := NewSessionState()
	paused := false
	tr, err := NewOutboundTransformerWithConfig(&Config{
		APIKeyProvider: auth.NewStaticKeyProvider("devin-session-token$abc"),
		SessionState:   state,
		IsPaused:       func() bool { return paused },
	})
	require.NoError(t, err)
	devinTr := tr.(*OutboundTransformer)
	req, err := devinTr.TransformRequest(context.Background(), &llm.Request{
		Model:  "gpt-6.3-astra",
		Stream: lo.ToPtr(true),
		Messages: []llm.Message{
			{Role: "system", Content: llm.MessageContent{Content: lo.ToPtr("SYSTEM RULES")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hello")}},
		},
	})
	require.NoError(t, err)

	fake := &fakeDevinExecutor{}
	exec := devinTr.CustomizeExecutor(fake)

	stream, err := exec.DoStream(context.Background(), req)
	require.NoError(t, err)
	var text string
	for stream.Next() {
		ev := stream.Current()
		if ev.Type == eventTypeFrame {
			var f ChatFrame
			require.NoError(t, json.Unmarshal(ev.Data, &f))
			text += string(f.Text)
		}
	}
	require.NoError(t, stream.Err())
	require.Equal(t, "retried ok", text)
	require.Equal(t, 2, fake.calls)
	require.Equal(t, ".", string(findBytesField(fake.reqs[1].Body[5:], 2)))

	var cr ChatRequest
	require.NoError(t, json.Unmarshal(req.Body, &cr))
	require.True(t, state.SystemInUser(cr.PolicyKey))

	// When IsPaused() returns true, both Do and DoStream return 503 devin_plan_fallback without calling upstream.
	paused = true
	_, doErr := exec.Do(context.Background(), req)
	var respErr *llm.ResponseError
	require.ErrorAs(t, doErr, &respErr)
	require.Equal(t, http.StatusServiceUnavailable, respErr.StatusCode)
	require.Equal(t, FallbackErrorCode, respErr.Detail.Code)

	_, streamErr := exec.DoStream(context.Background(), req)
	require.ErrorAs(t, streamErr, &respErr)
	require.Equal(t, http.StatusServiceUnavailable, respErr.StatusCode)
	require.Equal(t, 2, fake.calls)
}

func TestExecutor_VerifyTokenAndAccountPauseCallbacks(t *testing.T) {
	var mode string
	var statusHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, UserStatusPath, r.URL.Path)
		statusHits++
		switch mode {
		case "valid":
			// Build minimal protobuf UserStatus: field 1 (user_status) -> field 13 (plan_status) -> field 1 (plan_info) -> field 2 (plan_name = "Teams").
			planInfo := appendStringField(nil, 2, "Teams")
			planStatus := appendBytesField(nil, 1, planInfo)
			userStatus := appendBytesField(nil, 13, planStatus)
			_, _ = w.Write(appendBytesField(nil, 1, userStatus))
		case "empty200":
			w.WriteHeader(http.StatusOK)
		case "json_unauth":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":"unauthenticated","message":"expired"}`))
		case "401":
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer srv.Close()

	var checks []TokenCheckResult
	var seenStatuses []UserStatus
	var pauses []ClassifiedError

	tr, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:        srv.URL,
		APIKeyProvider: auth.NewStaticKeyProvider("devin-session-token$xyz"),
		HTTPClient:     httpclient.NewHttpClient(),
		OnTokenVerified: func(_ context.Context, r TokenCheckResult, _ error) {
			checks = append(checks, r)
		},
		OnUserStatus: func(_ context.Context, st UserStatus) {
			seenStatuses = append(seenStatuses, st)
		},
		OnAccountPause: func(_ context.Context, ce ClassifiedError) {
			pauses = append(pauses, ce)
		},
	})
	require.NoError(t, err)
	devinTr := tr.(*OutboundTransformer)
	exec := devinTr.CustomizeExecutor(&fakeDevinExecutor{}).(*devinExecutor)

	mode = "valid"
	exec.verifyToken(context.Background())
	mode = "empty200"
	exec.verifyToken(context.Background())
	mode = "json_unauth"
	exec.verifyToken(context.Background())
	mode = "401"
	exec.verifyToken(context.Background())

	require.Equal(t, 4, statusHits)
	require.Equal(t, []TokenCheckResult{TokenCheckValid, TokenCheckUnknown, TokenCheckInvalid, TokenCheckInvalid}, checks)
	require.Len(t, seenStatuses, 1)
	require.Equal(t, "Teams", seenStatuses[0].Plan)

	// HTTP 403 triggers OnAccountPause.
	exec.handleHTTPError(context.Background(), &httpclient.Error{StatusCode: http.StatusForbidden, Body: []byte("forbidden")}, 0)
	require.Len(t, pauses, 1)
	require.Equal(t, PauseReasonAccountAccess, pauses[0].PauseReason)

	// End-stream quota error triggers OnAccountPause as well.
	_, _, err = aggregateEvents(streamOptions{
		model:          "swe-2.1",
		onAccountPause: func(ce ClassifiedError) { pauses = append(pauses, ce) },
	}, []*httpclient.StreamEvent{
		endEvent(&endStreamError{Code: "failed_precondition", Message: "weekly quota exhausted"}),
	})
	require.Error(t, err)
	require.Len(t, pauses, 2)
	require.Equal(t, PauseReasonDevinQuota, pauses[1].PauseReason)
	require.NotNil(t, pauses[1].Pause)
	require.True(t, pauses[1].Pause.UntilReset)
	require.True(t, pauses[1].Pause.WeeklyReset)
}

func TestOutbound_StrictHeaderAllowlistAndWireIsolation(t *testing.T) {
	const secretToken = "devin-session-token$super-secret-token"
	var seenHeaders http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenHeaders = r.Header.Clone()
		w.Header().Set("Content-Type", "application/connect+proto")
		// Emit a single valid Connect frame (provider=87, text="ok") + empty end_stream.
		usage := appendVarintField(nil, 6, ProviderChatGPTPlan)
		frame := appendBytesField(appendStringField(nil, 3, "ok"), 7, usage)
		_, _ = w.Write(encodeConnectFrame(frame))
		// End-of-stream frame: flag 0x02 + length 2 + "{}"
		_, _ = w.Write([]byte{0x02, 0, 0, 0, 2, '{', '}'})
	}))
	defer srv.Close()

	tr, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:        srv.URL,
		APIKeyProvider: auth.NewStaticKeyProvider(secretToken),
	})
	require.NoError(t, err)
	devinTr := tr.(*OutboundTransformer)
	require.False(t, devinTr.AllowPassThroughBody(context.Background(), nil, nil))

	req, err := devinTr.TransformRequest(context.Background(), &llm.Request{
		Model: "gpt-6-sol",
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("ping")}},
		},
	})
	require.NoError(t, err)

	// TransformRequest emits exact Devin Connect-RPC headers without User-Agent and populates non-secret JSONBody.
	require.Equal(t, "application/connect+proto", req.Headers.Get("Content-Type"))
	require.Equal(t, "1", req.Headers.Get("Connect-Protocol-Version"))
	require.Equal(t, "*/*", req.Headers.Get("Accept"))
	require.Equal(t, "Basic "+secretToken+"-"+secretToken, req.Headers.Get("Authorization"))
	require.NotEmpty(t, req.Headers.Get("Sentry-Trace"))
	_, hasLoggedUA := req.Headers["User-Agent"]
	require.False(t, hasLoggedUA)
	require.NotEmpty(t, req.JSONBody)
	require.Contains(t, string(req.JSONBody), `"client_name":"devin-cli"`)
	require.Contains(t, string(req.JSONBody), `"client_version":"3000.17.16"`)
	require.Contains(t, string(req.JSONBody), `"generation_config"`)
	require.NotContains(t, string(req.JSONBody), secretToken)

	// MergeInboundRequest must not copy any client headers into Devin's request.
	inbound := &httpclient.Request{
		Headers: http.Header{
			"User-Agent":      []string{"codex_cli_rs/0.99.0"},
			"X-Stainless-Os":  []string{"linux"},
			"X-Title":         []string{"OpenCode"},
			"Http-Referer":    []string{"https://example.com"},
			"X-Custom-Header": []string{"leak"},
		},
	}
	merged := httpclient.MergeInboundRequest(req, inbound)
	_, hasMergedUA := merged.Headers["User-Agent"]
	require.False(t, hasMergedUA)
	require.Empty(t, merged.Headers.Get("X-Stainless-Os"))
	require.Empty(t, merged.Headers.Get("X-Title"))
	require.Empty(t, merged.Headers.Get("X-Custom-Header"))

	// Even if a middleware or header override injects extra headers into req.Headers,
	// prepareWireRequest must strip them and emit ONLY the 5 cpr-devin headers (with zero User-Agent on the wire).
	merged.Headers.Set("User-Agent", "axonhub/1.0")
	merged.Headers.Set("X-Injected-Override", "must-not-escape")

	hc := httpclient.NewHttpClientWithClient(srv.Client())
	exec := devinTr.CustomizeExecutor(hc)
	resp, err := exec.Do(context.Background(), merged)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	_, wireHasUA := seenHeaders["User-Agent"]
	require.False(t, wireHasUA, "Devin wire request must not send User-Agent")
	require.Empty(t, seenHeaders.Get("X-Injected-Override"))
	require.Equal(t, "application/connect+proto", seenHeaders.Get("Content-Type"))
	require.Equal(t, "1", seenHeaders.Get("Connect-Protocol-Version"))
	require.Equal(t, "*/*", seenHeaders.Get("Accept"))
	require.Equal(t, "Basic "+secretToken+"-"+secretToken, seenHeaders.Get("Authorization"))
	require.Equal(t, req.Headers.Get("Sentry-Trace"), seenHeaders.Get("Sentry-Trace"))
	require.Same(t, merged, resp.Request)
}

func TestAggregateStreamChunks_CompletionMetadataAndNoSideEffects(t *testing.T) {
	replyCalls := 0
	fallbackCalls := 0
	tr, err := NewOutboundTransformerWithConfig(&Config{
		APIKeyProvider: auth.NewStaticKeyProvider("devin-session-token$test"),
		FallbackMode:   FallbackModeLenient,
		OnReply: func(_ context.Context, _ ReplyEvent) {
			replyCalls++
		},
		OnFallback: func(_ context.Context, _ FallbackEvent) {
			fallbackCalls++
		},
	})
	require.NoError(t, err)
	devinTr := tr.(*OutboundTransformer)

	req, err := devinTr.TransformRequest(context.Background(), &llm.Request{
		Model:           "gpt-6.3-astra",
		ReasoningEffort: "xhigh",
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("ping")}},
		},
		Tools: []llm.Tool{{
			Type: llm.ToolTypeFunction,
			Function: llm.Function{
				Name:        "search",
				Description: "Search files",
				Parameters:  json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`),
			},
		}},
	})
	require.NoError(t, err)

	// Logged JSONBody exposes readable role, effective reasoning_effort, parsed tool schema, and clean top_p.
	var logged map[string]any
	require.NoError(t, json.Unmarshal(req.JSONBody, &logged))
	require.Equal(t, "connect+proto", logged["protocol"])
	require.Equal(t, "xhigh", logged["reasoning_effort"])
	require.Equal(t, 0.95, logged["generation_config"].(map[string]any)["top_p"])
	prompts := logged["prompts"].([]any)
	require.Equal(t, "user", prompts[0].(map[string]any)["role"])
	tools := logged["tools"].([]any)
	_, paramsIsObj := tools[0].(map[string]any)["parameters"].(map[string]any)
	require.True(t, paramsIsObj, "tool parameters in JSONBody should be parsed JSON object")

	chunks := []*httpclient.StreamEvent{
		frameEvent(t, ChatFrame{
			Usage: []UsageRecord{{
				APIProvider: lo.ToPtr(ProviderChatGPTPlan),
				ModelUID:    "gpt-6-3-astra-xhigh",
			}},
		}),
		frameEvent(t, ChatFrame{
			Thinking:  []byte("checking"),
			Text:      []byte("PONG"),
			Signature: []byte("sig-1"),
		}),
		frameEvent(t, ChatFrame{
			StopReason: lo.ToPtr(uint64(0)),
			Usage: []UsageRecord{{
				InputTokens:     lo.ToPtr(uint64(100)),
				CacheReadTokens: lo.ToPtr(uint64(40)),
				OutputTokens:    lo.ToPtr(uint64(20)),
			}},
		}),
		endEvent(nil),
	}

	body, meta, err := devinTr.AggregateStreamChunks(context.Background(), req, chunks)
	require.NoError(t, err)
	require.True(t, meta.Completed)
	require.Equal(t, llm.AccountingEvidenceExplicitFinal, meta.AccountingEvidence)
	require.True(t, meta.AccountingFinal(llm.SourceEndCleanEOF))
	require.NotEmpty(t, meta.ID)
	require.NotNil(t, meta.Usage)
	require.Equal(t, int64(140), meta.Usage.PromptTokens)
	require.Equal(t, int64(20), meta.Usage.CompletionTokens)
	require.Equal(t, int64(40), meta.Usage.PromptTokensDetails.CachedTokens)
	require.Zero(t, replyCalls, "AggregateStreamChunks must not fire OnReply")
	require.Zero(t, fallbackCalls, "AggregateStreamChunks must not fire OnFallback")

	// Aggregated JSON includes Devin metadata and still decodes cleanly via TransformResponse.
	var parsed map[string]any
	require.NoError(t, json.Unmarshal(body, &parsed))
	devinMeta, ok := parsed["devin"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "gpt-6-3-astra-xhigh", devinMeta["model_uid"])
	require.Equal(t, "gpt-6.3-astra", devinMeta["canonical_model"])
	require.Equal(t, float64(ProviderChatGPTPlan), devinMeta["api_provider"])
	require.Equal(t, "chatgpt_plan", devinMeta["billing_route"])

	decodedResp, err := devinTr.TransformResponse(context.Background(), &httpclient.Response{Body: body})
	require.NoError(t, err)
	require.Equal(t, "PONG", *decodedResp.Choices[0].Message.Content.Content)

	// Partial stream without end_stream returns Completed=false without failing aggregation.
	partialBody, partialMeta, err := devinTr.AggregateStreamChunks(context.Background(), req, chunks[:2])
	require.NoError(t, err)
	require.NotEmpty(t, partialBody)
	require.False(t, partialMeta.Completed)
	require.Equal(t, llm.AccountingEvidenceUnavailable, partialMeta.AccountingEvidence)
}

func TestStream_MultiPartReasoningStreamingAndAggregation(t *testing.T) {
	largeSig := bytes.Repeat([]byte("a"), reasoningPartBytes+1024)
	events := []*httpclient.StreamEvent{
		frameEvent(t, ChatFrame{
			Usage: []UsageRecord{{APIProvider: lo.ToPtr(ProviderChatGPTPlan)}},
		}),
		frameEvent(t, ChatFrame{
			Text:      []byte("done"),
			Signature: largeSig,
		}),
		endEvent(nil),
	}

	s := transformEventStream(streamOptions{
		model:      "gpt-6.3-astra",
		accountKey: "acct",
		planBilled: true,
		strict:     true,
	}, streams.SliceStream(events))

	var sigChunks []string
	var itemIDs []string
	for s.Next() {
		chunk := s.Current()
		if chunk == nil || chunk == llm.DoneResponse || len(chunk.Choices) == 0 || chunk.Choices[0].Delta == nil {
			continue
		}
		d := chunk.Choices[0].Delta
		if d.ReasoningSignature != nil && *d.ReasoningSignature != "" {
			sigChunks = append(sigChunks, *d.ReasoningSignature)
			itemIDs = append(itemIDs, d.ID)
		}
	}
	require.NoError(t, s.Err())
	require.GreaterOrEqual(t, len(sigChunks), 2, "large reasoning signature must stream each split part")
	require.NotEqual(t, itemIDs[0], itemIDs[1], "each split reasoning part must have a distinct item ID")

	resp, _, meta, err := aggregateEventsWithMeta(streamOptions{
		model:      "gpt-6.3-astra",
		accountKey: "acct",
		planBilled: true,
		strict:     true,
	}, events, true)
	require.NoError(t, err)
	require.True(t, meta.Completed)
	require.Len(t, resp.Choices[0].Message.ReasoningItems, len(sigChunks))
}

func TestStream_MidStreamAndFinalFrameProviderFallback(t *testing.T) {
	t.Run("87 on initial frame then 66 on final frame triggers pause and records 66", func(t *testing.T) {
		var fallbacks []FallbackEvent
		var replies []ReplyEvent

		events := []*httpclient.StreamEvent{
			frameEvent(t, ChatFrame{
				Usage: []UsageRecord{{
					APIProvider:    lo.ToPtr(ProviderChatGPTPlan),
					ModelUID:       "gpt-6-3-astra-xhigh",
					PlanBilledFlag: lo.ToPtr(uint64(1)),
				}},
			}),
			frameEvent(t, ChatFrame{Text: []byte("final answer")}),
			// ChatGPT hit limit; Devin completed the reply on Devin credits (66) and omitted field 13.
			frameEvent(t, ChatFrame{
				StopReason: lo.ToPtr(uint64(0)),
				Usage: []UsageRecord{{
					APIProvider:     lo.ToPtr(ProviderDevinCredits),
					InputTokens:     lo.ToPtr(uint64(500)),
					CacheReadTokens: lo.ToPtr(uint64(239843)),
					OutputTokens:    lo.ToPtr(uint64(181)),
					ModelUID:        "gpt-6-3-astra-xhigh",
				}},
			}),
			// Second trailing 66 frame must not double-fire onFallback.
			frameEvent(t, ChatFrame{
				Usage: []UsageRecord{{
					APIProvider: lo.ToPtr(ProviderDevinCredits),
				}},
			}),
			endEvent(nil),
		}

		opts := streamOptions{
			model:      "gpt-6.3-astra",
			planBilled: true,
			strict:     true,
			cooldown:   15 * time.Minute,
			onFallback: func(ev FallbackEvent) { fallbacks = append(fallbacks, ev) },
			onReply:    func(ev ReplyEvent) { replies = append(replies, ev) },
		}

		s := transformEventStream(opts, streams.SliceStream(events))
		var text strings.Builder
		for s.Next() {
			c := s.Current()
			if c != nil && c != llm.DoneResponse && len(c.Choices) > 0 && c.Choices[0].Delta != nil && c.Choices[0].Delta.Content.Content != nil {
				text.WriteString(*c.Choices[0].Delta.Content.Content)
			}
		}
		require.NoError(t, s.Err())
		require.Equal(t, "final answer", text.String())

		// onFallback must fire exactly once with 87 -> 66 and Aborted=false (content was already emitted).
		require.Len(t, fallbacks, 1)
		require.Equal(t, ProviderChatGPTPlan, fallbacks[0].InitialAPIProvider)
		require.Equal(t, ProviderDevinCredits, fallbacks[0].APIProvider)
		require.False(t, fallbacks[0].Aborted)
		require.Equal(t, 15*time.Minute, fallbacks[0].Cooldown)

		// onReply must report the final authoritative api_provider=66 (not initial 87).
		require.Len(t, replies, 1)
		require.True(t, replies[0].ProviderSeen)
		require.Equal(t, ProviderDevinCredits, replies[0].APIProvider)
		require.Equal(t, uint64(239843), replies[0].CacheReadTokens)
		require.Equal(t, uint64(181), replies[0].OutputTokens)

		// Aggregated execution response metadata must expose 87 -> 66 fallback and clear stale field 13.
		tr, err := NewOutboundTransformerWithConfig(&Config{
			APIKeyProvider: auth.NewStaticKeyProvider("devin-session-token$test"),
			FallbackMode:   FallbackModeStrict,
		})
		require.NoError(t, err)
		req, err := tr.TransformRequest(context.Background(), &llm.Request{
			Model:    "gpt-6.3-astra",
			Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}}},
		})
		require.NoError(t, err)

		body, meta, err := tr.AggregateStreamChunks(context.Background(), req, events)
		require.NoError(t, err)
		require.True(t, meta.Completed)

		var parsed map[string]any
		require.NoError(t, json.Unmarshal(body, &parsed))
		devinMeta := parsed["devin"].(map[string]any)
		require.Equal(t, float64(ProviderChatGPTPlan), devinMeta["initial_api_provider"])
		require.Equal(t, float64(ProviderDevinCredits), devinMeta["api_provider"])
		require.Equal(t, "devin_credits", devinMeta["billing_route"])
		require.Equal(t, true, devinMeta["plan_fallback"])
		_, hasField13 := devinMeta["plan_billed_flag"]
		require.False(t, hasField13, "stale field 13 from initial 87 frame must be cleared on fallback to 66")
	})

	t.Run("87 then 66 before any content in strict mode still aborts immediately", func(t *testing.T) {
		var fallbacks []FallbackEvent
		events := []*httpclient.StreamEvent{
			frameEvent(t, ChatFrame{
				Usage: []UsageRecord{{APIProvider: lo.ToPtr(ProviderChatGPTPlan)}},
			}),
			frameEvent(t, ChatFrame{
				Usage: []UsageRecord{{APIProvider: lo.ToPtr(ProviderDevinCredits)}},
			}),
			frameEvent(t, ChatFrame{Text: []byte("must not be emitted")}),
			endEvent(nil),
		}

		s := transformEventStream(streamOptions{
			model:      "gpt-6.3-astra",
			planBilled: true,
			strict:     true,
			cooldown:   15 * time.Minute,
			onFallback: func(ev FallbackEvent) { fallbacks = append(fallbacks, ev) },
		}, streams.SliceStream(events))

		for s.Next() {
			t.Fatalf("unexpected chunk emitted before strict fallback abort: %+v", s.Current())
		}
		var respErr *llm.ResponseError
		require.ErrorAs(t, s.Err(), &respErr)
		require.Equal(t, http.StatusServiceUnavailable, respErr.StatusCode)
		require.Equal(t, FallbackErrorCode, respErr.Detail.Code)
		require.Len(t, fallbacks, 1)
		require.Equal(t, ProviderChatGPTPlan, fallbacks[0].InitialAPIProvider)
		require.Equal(t, ProviderDevinCredits, fallbacks[0].APIProvider)
		require.True(t, fallbacks[0].Aborted)
	})

	t.Run("normal 87 reply with field 13 does not trigger fallback", func(t *testing.T) {
		fallbackCount := 0
		events := []*httpclient.StreamEvent{
			frameEvent(t, ChatFrame{
				Usage: []UsageRecord{{APIProvider: lo.ToPtr(ProviderChatGPTPlan), ModelUID: "gpt-6-3-astra-xhigh"}},
			}),
			frameEvent(t, ChatFrame{Text: []byte("ok")}),
			frameEvent(t, ChatFrame{
				StopReason: lo.ToPtr(uint64(0)),
				Usage: []UsageRecord{{
					APIProvider:    lo.ToPtr(ProviderChatGPTPlan),
					InputTokens:    lo.ToPtr(uint64(10)),
					OutputTokens:   lo.ToPtr(uint64(5)),
					PlanBilledFlag: lo.ToPtr(uint64(1)),
				}},
			}),
			endEvent(nil),
		}

		_, devinMeta, meta, err := aggregateEventsWithMeta(streamOptions{
			model:      "gpt-6.3-astra",
			planBilled: true,
			strict:     true,
			onFallback: func(FallbackEvent) { fallbackCount++ },
		}, events, true)
		require.NoError(t, err)
		require.True(t, meta.Completed)
		require.Zero(t, fallbackCount)
		require.NotNil(t, devinMeta)
		require.Nil(t, devinMeta.InitialAPIProvider)
		require.Equal(t, ProviderChatGPTPlan, *devinMeta.APIProvider)
		require.Equal(t, "chatgpt_plan", devinMeta.BillingRoute)
		require.False(t, devinMeta.PlanFallback)
		require.NotNil(t, devinMeta.PlanBilledFlag)
		require.Equal(t, uint64(1), *devinMeta.PlanBilledFlag)
	})
}
