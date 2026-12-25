// 职责: 验证 Amp 渠道核心转换器、凭证解析与刷新旋转、路由表解析以及端到端流式/非流式 RivetKit WebSocket 执行器行为。
// 关联文件:
//   llm/transformer/amp/auth.go
//   llm/transformer/amp/client.go
//   llm/transformer/amp/request.go
//   llm/transformer/amp/outbound.go
//   llm/transformer/amp/aggregate.go
// 遵循的 Rules:
//   .agents/rules/go-general.md

package amp

import (
	"context"
	"encoding/base64"
	"encoding/json"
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

func makeTestJWT(exp time.Time) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	payload, _ := json.Marshal(map[string]any{"exp": exp.Unix(), "sub": "user_test"})
	body := base64.RawURLEncoding.EncodeToString(payload)
	return hdr + "." + body + ".sig"
}

func TestParseCredentials(t *testing.T) {
	t.Run("axonhub oauth json", func(t *testing.T) {
		jwt := makeTestJWT(time.Now().Add(10 * time.Minute))
		raw := `{"access_token":"` + jwt + `","refresh_token":"rt_123","client_id":"client_abc"}`
		creds, isStatic, err := ParseCredentials(raw, DefaultBaseURL)
		require.NoError(t, err)
		require.False(t, isStatic)
		require.Equal(t, jwt, creds.AccessToken)
		require.Equal(t, "rt_123", creds.RefreshToken)
		require.Equal(t, "client_abc", creds.ClientID)
		require.False(t, creds.ExpiresAt.IsZero())
	})

	t.Run("amp cli secrets.json", func(t *testing.T) {
		jwt := makeTestJWT(time.Now().Add(10 * time.Minute))
		raw := `{"apiKey@https://ampcode.com/":"` + jwt + `","oauth-refresh-token@https://ampcode.com/":"rt_cli"}`
		creds, isStatic, err := ParseCredentials(raw, DefaultBaseURL)
		require.NoError(t, err)
		require.False(t, isStatic)
		require.Equal(t, jwt, creds.AccessToken)
		require.Equal(t, "rt_cli", creds.RefreshToken)
	})

	t.Run("static sgamp api key", func(t *testing.T) {
		creds, isStatic, err := ParseCredentials("sgamp_user_secret123", DefaultBaseURL)
		require.NoError(t, err)
		require.True(t, isStatic)
		require.Equal(t, "sgamp_user_secret123", creds.AccessToken)
		require.Empty(t, creds.RefreshToken)
	})

	t.Run("raw refresh token", func(t *testing.T) {
		creds, isStatic, err := ParseCredentials("rt_raw_value_only", DefaultBaseURL)
		require.NoError(t, err)
		require.False(t, isStatic)
		require.Empty(t, creds.AccessToken)
		require.Equal(t, "rt_raw_value_only", creds.RefreshToken)
	})
}

func TestTokenProvider_RefreshAndConflictAdoption(t *testing.T) {
	newJWT := makeTestJWT(time.Now().Add(5 * time.Minute))
	winnerJWT := makeTestJWT(time.Now().Add(5 * time.Minute))

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/auth/oauth-config":
			_ = json.NewEncoder(w).Encode(OAuthConfig{
				ClientID: "client_test",
				APIURL:   srv.URL,
			})
		case "/user_management/authenticate":
			require.NoError(t, r.ParseForm())
			require.Equal(t, "refresh_token", r.Form.Get("grant_type"))
			require.Equal(t, "rt_old", r.Form.Get("refresh_token"))
			require.Equal(t, "client_test", r.Form.Get("client_id"))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  newJWT,
				"refresh_token": "rt_rotated",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	var persisted *oauth.OAuthCredentials
	provider, err := NewTokenProvider(TokenProviderParams{
		BaseURL: srv.URL,
		Credentials: &oauth.OAuthCredentials{
			AccessToken:  makeTestJWT(time.Now().Add(-1 * time.Minute)),
			RefreshToken: "rt_old",
		},
		OnRefreshed: func(_ context.Context, refreshed *oauth.OAuthCredentials) error {
			persisted = refreshed
			return &oauth.CredentialConflictError{
				Credentials: &oauth.OAuthCredentials{
					AccessToken:  winnerJWT,
					RefreshToken: "rt_winner",
					ExpiresAt:    time.Now().Add(5 * time.Minute),
				},
			}
		},
	})
	require.NoError(t, err)

	tok, err := provider.GetToken(context.Background())
	require.NoError(t, err)
	require.Equal(t, winnerJWT, tok)
	require.NotNil(t, persisted)
	require.Equal(t, "rt_rotated", persisted.RefreshToken)
}

func TestParseCostInfoRouting(t *testing.T) {
	t.Run("chatgpt subscription zero cost", func(t *testing.T) {
		info := &ThreadDisplayCostInfo{
			Title:            "Ping",
			CostBreakdownURL: "https://ampcode.com/threads/T-1/usage",
			DisplayText: "# Thread Usage\n\nChatGPT was used for some inference.\n\n## Model Routing\n\n| Model ID | Purpose | Routing | Requests | Cost |\n| --- | --- | --- | ---: | ---: |\n| openai/gpt-6-luna | Agent | Via [ChatGPT](https://ampcode.com/settings/model-routing#123) | 1 | $0.00 |\n",
		}
		entries, route, paid := ParseCostInfoRouting(info)
		require.Len(t, entries, 1)
		require.Equal(t, "Via ChatGPT", entries[0].Routing)
		require.Equal(t, "chatgpt_subscription", route)
		require.False(t, paid)
	})

	t.Run("amp paid credits fallback", func(t *testing.T) {
		cost := 0.042
		info := &ThreadDisplayCostInfo{
			TotalCostUSD:  &cost,
			CostBreakdown: &CostBreakdown{PaidUSD: 0.042},
			DisplayText:   "# Thread Usage\n\nCost: $0.042\n",
		}
		_, route, paid := ParseCostInfoRouting(info)
		require.Equal(t, "amp_credits", route)
		require.True(t, paid)
	})
}

func TestBuildAmpChatRequest_ToolSearchAllowedWithoutExclude(t *testing.T) {
	req := &llm.Request{
		Model:           "openai/gpt-6-luna",
		ReasoningEffort: "low",
		Messages: []llm.Message{
			{Role: "system", Content: llm.MessageContent{Content: lo.ToPtr("Be concise.")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("Search tools")}},
		},
		Tools: []llm.Tool{{
			Type: "function",
			Function: llm.Function{
				Name:        "tool_search",
				Description: "Custom caller tool named tool_search",
				Parameters:  json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`),
			},
		}},
	}
	chatReq, err := buildAmpChatRequest(req, DefaultHostname, "/User/Runner/WorkSpace/2026-12-25", "2026-12-25")
	require.NoError(t, err)
	require.Equal(t, []string{"tool_search"}, chatReq.ToolNames)
	require.Len(t, chatReq.Tools, 1)
	require.Equal(t, false, chatReq.Tools[0].Meta["deferred"])
	require.Equal(t, false, chatReq.Tools[0].Meta["programmaticallyCallable"])
	require.Equal(t, DefaultHostname, chatReq.Environment.Hostname)
	require.Equal(t, "/User/Runner/WorkSpace/2026-12-25", chatReq.Environment.WorkingDirectory)
	require.Equal(t, "2026-12-25", chatReq.Environment.ProjectDisplay)
}

func TestOutboundTransformer_StreamAndNonStreamEndToEnd(t *testing.T) {
	const threadID = "T-01a2ad00-0000-7000-8000-000000000001"
	var bootstrapHostname, bootstrapWorkDir, bootstrapDisplay string
	var fallbackTriggered atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{
				ThreadID:         threadID,
				WSToken:          "ws_tok_test",
				UsesThreadActors: true,
				ExecutorType:     "local-client",
				OwnerUserID:      "user_1",
				ThreadVersion:    0,
			})
		case r.URL.Path == "/api/internal" && r.URL.RawQuery == "threadDisplayCostInfo":
			cost := 0.015
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"result": ThreadDisplayCostInfo{
					Title:            "Test",
					TotalCostUSD:     &cost,
					CostBreakdown:    &CostBreakdown{PaidUSD: 0.015},
					CostBreakdownURL: "https://ampcode.com/threads/" + threadID + "/usage",
					DisplayText:      "# Thread Usage\n\nCost: $0.015\n",
				},
			})
		case r.URL.Path == "/actors/gateway/threadActor/request/context-analysis":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"analysis": ContextAnalysis{
					Model:            "gpt-6-luna",
					MaxContextTokens: 272000,
					TotalTokens:      87,
					FreeSpace:        271913,
				},
			})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
				Subprotocols: []string{"rivet"},
			})
			if err != nil {
				return
			}
			defer conn.CloseNow()

			ctx := r.Context()
			for {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				if string(data) == "ping" {
					_ = conn.Write(ctx, websocket.MessageText, []byte("pong"))
					continue
				}
				var rpc struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				switch rpc.Method {
				case "executor_bootstrap":
					var bp struct {
						Environment struct {
							Hostname         string `json:"hostname"`
							WorkingDirectory string `json:"workingDirectory"`
							Trees            []struct {
								DisplayName string `json:"displayName"`
							} `json:"trees"`
						} `json:"environment"`
					}
					_ = json.Unmarshal(rpc.Params, &bp)
					bootstrapHostname = bp.Environment.Hostname
					bootstrapWorkDir = bp.Environment.WorkingDirectory
					if len(bp.Environment.Trees) > 0 {
						bootstrapDisplay = bp.Environment.Trees[0].DisplayName
					}
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
					}))
				case "client_resume":
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
					}))
				case "client_append_user_msg":
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
					}))
					// Stream thinking + text + final message_added + idle state_changed.
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "event",
						"params": map[string]any{
							"type": "message_delta", "index": 0,
							"delta": map[string]any{"type": "thinking_delta", "index": 0, "thinking": "hmm"},
						},
					}))
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "event",
						"params": map[string]any{
							"type": "message_delta", "index": 0,
							"delta": map[string]any{"type": "text_delta", "index": 1, "text": "Hello Amp"},
						},
					}))
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "event",
						"params": map[string]any{
							"type": "message_added", "index": 0,
							"message": map[string]any{
								"role":      "assistant",
								"messageId": "M-123",
								"content": []map[string]any{
									{"type": "thinking", "thinking": "hmm"},
									{"type": "text", "text": "Hello Amp"},
								},
								"usage": map[string]any{
									"model":            "gpt-6-luna",
									"inputTokens":      80,
									"totalInputTokens": 80,
									"outputTokens":     7,
								},
								"state": map[string]any{"type": "complete", "stopReason": "end_turn"},
							},
						},
					}))
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "event",
						"params": map[string]any{
							"type":  "state_changed",
							"state": map[string]any{"state": "idle"},
						},
					}))
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tokens, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test_key"},
		StaticKey:   true,
	})
	require.NoError(t, err)

	pool := NewThreadPool()
	defer pool.Close()

	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:                   srv.URL,
		Hostname:                  DefaultHostname,
		WorkspaceBase:             DefaultWorkspaceBase,
		TokenProvider:             tokens,
		ThreadPool:                pool,
		PreventPaidCreditFallback: true,
		IncludeCostInfo:           true,
		IncludeContextAnalysis:    true,
		OnPaidCreditFallback: func(_ context.Context, ev PaidCreditFallbackEvent) {
			fallbackTriggered.Add(1)
			require.Equal(t, threadID, ev.ThreadID)
		},
	})
	require.NoError(t, err)

	httpReq, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:    "openai/gpt-6-luna",
		Stream:   lo.ToPtr(true),
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}}},
	})
	require.NoError(t, err)
	require.Equal(t, llm.APIFormatAmpThread.String(), httpReq.APIFormat)

	var observedHeaders http.Header
	httpReq.OnResponseHeaders = func(_ context.Context, hdr http.Header) {
		observedHeaders = hdr.Clone()
	}

	exec := out.CustomizeExecutor(httpclient.NewHttpClient())
	rawStream, err := exec.DoStream(context.Background(), httpReq)
	require.NoError(t, err)

	var rawChunks []*httpclient.StreamEvent
	for rawStream.Next() {
		rawChunks = append(rawChunks, rawStream.Current())
	}
	require.NoError(t, rawStream.Err())
	require.NoError(t, rawStream.Close())

	// Verify bootstrap env defaulted to Halley-MacbookPro + dated workspace path.
	require.Equal(t, "Halley-MacbookPro", bootstrapHostname)
	require.True(t, strings.HasPrefix(bootstrapWorkDir, "file:///User/Runner/WorkSpace/"))
	require.Len(t, bootstrapDisplay, len("2006-01-02"))

	// Verify synthetic headers include thread link + billing route.
	require.Equal(t, threadID, observedHeaders.Get("X-Amp-Thread-Id"))
	require.Equal(t, srv.URL+"/threads/"+threadID, observedHeaders.Get("X-Amp-Thread-Url"))
	require.Equal(t, "amp_credits", observedHeaders.Get("X-Amp-Billing-Route"))
	require.Equal(t, int32(1), fallbackTriggered.Load())

	// Verify AggregateStreamChunks produces full response_body.amp and authoritative usage accounting.
	aggBody, meta, err := out.AggregateStreamChunks(context.Background(), httpReq, rawChunks)
	require.NoError(t, err)
	require.True(t, meta.Completed)
	require.Equal(t, threadID, meta.ID)
	require.Equal(t, llm.AccountingEvidenceExplicitFinal, meta.AccountingEvidence)
	require.NotNil(t, meta.Usage)
	require.Equal(t, int64(80), meta.Usage.PromptTokens)
	require.Equal(t, int64(7), meta.Usage.CompletionTokens)

	var decoded aggregatedAmpResponse
	require.NoError(t, json.Unmarshal(aggBody, &decoded))
	require.NotNil(t, decoded.Amp)
	require.Equal(t, threadID, decoded.Amp.ThreadID)
	require.Equal(t, "openai/gpt-6-luna", decoded.Amp.Model)
	require.Equal(t, "gpt-6-luna", decoded.Amp.RawUpstreamModel)
	require.Equal(t, "amp_credits", decoded.Amp.BillingRoute)
	require.True(t, decoded.Amp.PaidCreditsUsed)
	require.NotNil(t, decoded.Amp.ContextAnalysis)
	require.Equal(t, int64(87), decoded.Amp.ContextAnalysis.TotalTokens)

	// Verify TransformResponse drops "amp" metadata and returns clean *llm.Response.
	clientResp, err := out.TransformResponse(context.Background(), &httpclient.Response{Body: aggBody})
	require.NoError(t, err)
	require.Equal(t, "Hello Amp", *clientResp.Choices[0].Message.Content.Content)
	require.Equal(t, "hmm", *clientResp.Choices[0].Message.ReasoningContent)
}

func TestResponsesAPI_CustomToolStreamAndPoolReuse(t *testing.T) {
	ctx := context.Background()
	in := responses.NewInboundTransformer()
	tokens, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     DefaultBaseURL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test_key"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:       DefaultBaseURL,
		Hostname:      DefaultHostname,
		WorkspaceBase: DefaultWorkspaceBase,
		TokenProvider: tokens,
	})
	require.NoError(t, err)

	reqBody := `{
		"model": "openai/gpt-6.3-astra",
		"instructions": "Be concise.",
		"reasoning": {"effort": "high"},
		"stream": true,
		"input": [{"type": "message", "role": "user", "content": "patch foo.go"}],
		"tools": [
			{
				"type": "custom",
				"name": "apply_patch",
				"description": "Apply a patch",
				"format": {"type": "grammar", "syntax": "lark", "definition": "start: /patch/"}
			},
			{
				"type": "function",
				"name": "tool_search",
				"description": "Search repo",
				"parameters": {"type": "object", "properties": {"q": {"type": "string"}}}
			}
		]
	}`

	llmReq, err := in.TransformRequest(ctx, &httpclient.Request{
		Headers: http.Header{"Content-Type": {"application/json"}},
		Body:    []byte(reqBody),
	})
	require.NoError(t, err)

	httpReq, err := out.TransformRequest(ctx, llmReq)
	require.NoError(t, err)

	var ampReq ampChatRequest
	require.NoError(t, json.Unmarshal(httpReq.Body, &ampReq))
	require.Equal(t, "high", ampReq.ReasoningEffort)
	require.Equal(t, []string{"apply_patch", "tool_search"}, ampReq.ToolNames)
	require.Equal(t, []string{"apply_patch"}, ampReq.CustomToolNames)
	require.Contains(t, ampReq.Tools[0].Description, "start: /patch/")
	require.Equal(t, []any{"input"}, ampReq.Tools[0].InputSchema["required"])

	patchPayload := "*** Begin Patch\n+hello\n*** End Patch"
	rawEvents := []*httpclient.StreamEvent{
		makeAmpStreamEvent(ampEventMeta, ampMetaPayload{
			ThreadID:        "T-resp-test-1",
			RequestedModel:  "openai/gpt-6.3-astra",
			CustomToolNames: []string{"apply_patch"},
			Created:         1700000000,
		}),
		makeAmpStreamEvent(ampEventToolCall, ampToolCallPayload{Index: 0, ID: "call_patch_1", Name: "apply_patch", Arguments: ""}),
		makeAmpStreamEvent(ampEventToolCall, ampToolCallPayload{Index: 0, ID: "call_patch_1", Name: "apply_patch", Arguments: `{"input":"*** Begin Patch\n`}),
		makeAmpStreamEvent(ampEventToolCall, ampToolCallPayload{Index: 0, ID: "call_patch_1", Name: "apply_patch", Arguments: `+hello\n*** End Patch"}`}),
		makeAmpStreamEvent(ampEventToolCall, ampToolCallPayload{Index: 1, ID: "call_search_2", Name: "tool_search", Arguments: `{"q":"auth"}`}),
		makeAmpStreamEvent(ampEventFinish, ampFinishPayload{
			MessageID:     "M-1",
			UpstreamModel: "openai/gpt-6.3-astra",
			RawUpstream:   "gpt-6.3-astra",
			StopReason:    "tool_calls",
			Usage:         &Usage{InputTokens: 40, OutputTokens: 20},
		}),
		makeAmpStreamEvent(ampEventDone, map[string]any{}),
	}

	// 1) Verify Responses SSE stream emits custom_tool_call without doubling Input, followed by function_call.
	llmStream, err := out.TransformStream(ctx, httpReq, streams.SliceStream(rawEvents))
	require.NoError(t, err)
	respStream, err := in.TransformStream(ctx, llmStream)
	require.NoError(t, err)

	var (
		customDeltaBuf strings.Builder
		customDoneIn   string
		customDoneSeen bool
		fnDoneArgs     string
		fnDoneSeen     bool
	)
	for respStream.Next() {
		ev := respStream.Current()
		var parsed map[string]any
		_ = json.Unmarshal(ev.Data, &parsed)
		switch ev.Type {
		case "response.custom_tool_call_input.delta":
			if d, ok := parsed["delta"].(string); ok {
				customDeltaBuf.WriteString(d)
			}
		case "response.custom_tool_call_input.done":
			customDoneSeen = true
			customDoneIn, _ = parsed["input"].(string)
		case "response.output_item.done":
			if item, ok := parsed["item"].(map[string]any); ok && item["type"] == "function_call" {
				fnDoneSeen = true
				fnDoneArgs, _ = item["arguments"].(string)
			}
		}
	}
	require.NoError(t, respStream.Err())
	require.True(t, customDoneSeen)
	require.Equal(t, patchPayload, customDeltaBuf.String())
	require.Equal(t, patchPayload, customDoneIn)
	require.True(t, fnDoneSeen)
	require.Equal(t, `{"q":"auth"}`, fnDoneArgs)

	// 2) Verify non-streaming Responses output contains custom_tool_call + function_call.
	aggBody, _, err := out.AggregateStreamChunks(ctx, httpReq, rawEvents)
	require.NoError(t, err)
	llmResp, err := out.TransformResponse(ctx, &httpclient.Response{Body: aggBody})
	require.NoError(t, err)
	httpResp, err := in.TransformResponse(ctx, llmResp)
	require.NoError(t, err)

	var respJSON struct {
		Output []struct {
			Type      string `json:"type"`
			CallID    string `json:"call_id"`
			Name      string `json:"name"`
			Input     string `json:"input"`
			Arguments string `json:"arguments"`
		} `json:"output"`
	}
	require.NoError(t, json.Unmarshal(httpResp.Body, &respJSON))
	require.Len(t, respJSON.Output, 2)
	require.Equal(t, "custom_tool_call", respJSON.Output[0].Type)
	require.Equal(t, "apply_patch", respJSON.Output[0].Name)
	require.Equal(t, patchPayload, respJSON.Output[0].Input)
	require.Equal(t, "function_call", respJSON.Output[1].Type)
	require.Equal(t, "tool_search", respJSON.Output[1].Name)
	require.Equal(t, `{"q":"auth"}`, respJSON.Output[1].Arguments)

	// 3) Verify Turn 2 Responses replay with custom_tool_call + custom_tool_call_output matches ThreadPool prefix
	// even when thinking/signature is omitted and function_call JSON has extra whitespace.
	turn1Conv := append(append([]ampMessage{}, ampReq.Messages...), ampMessage{
		Role:      "assistant",
		Thinking:  "internal thoughts stripped on replay",
		Signature: "sig_1",
		ToolCalls: []ampToolCall{
			{ID: "call_patch_1", Name: "apply_patch", Arguments: wrapCustomToolInput(patchPayload)},
			{ID: "call_search_2", Name: "tool_search", Arguments: `{"q":"auth"}`},
		},
	})
	toolSig := computeToolSignature(ampReq.Tools)
	key1 := conversationKey(ampReq.Model, ampReq.SystemPrompt, toolSig, turn1Conv)

	turn2Body := `{
		"model": "openai/gpt-6.3-astra",
		"instructions": "Be concise.",
		"input": [
			{"type": "message", "role": "user", "content": "patch foo.go"},
			{"type": "custom_tool_call", "call_id": "call_patch_1", "name": "apply_patch", "input": "*** Begin Patch\n+hello\n*** End Patch"},
			{"type": "function_call", "call_id": "call_search_2", "name": "tool_search", "arguments": "{ \"q\": \"auth\" }"},
			{"type": "custom_tool_call_output", "call_id": "call_patch_1", "output": "patched ok"},
			{"type": "function_call_output", "call_id": "call_search_2", "output": "found auth.go"}
		],
		"tools": [
			{
				"type": "custom",
				"name": "apply_patch",
				"description": "Apply a patch",
				"format": {"type": "grammar", "syntax": "lark", "definition": "start: /patch/"}
			},
			{
				"type": "function",
				"name": "tool_search",
				"description": "Search repo",
				"parameters": {"type": "object", "properties": {"q": {"type": "string"}}}
			}
		]
	}`
	turn2LLMReq, err := in.TransformRequest(ctx, &httpclient.Request{
		Headers: http.Header{"Content-Type": {"application/json"}},
		Body:    []byte(turn2Body),
	})
	require.NoError(t, err)
	turn2HTTPReq, err := out.TransformRequest(ctx, turn2LLMReq)
	require.NoError(t, err)
	var turn2AmpReq ampChatRequest
	require.NoError(t, json.Unmarshal(turn2HTTPReq.Body, &turn2AmpReq))

	key2Prefix := conversationKey(turn2AmpReq.Model, turn2AmpReq.SystemPrompt, computeToolSignature(turn2AmpReq.Tools), turn2AmpReq.Messages[:2])
	require.Equal(t, key1, key2Prefix, "Turn 2 Responses replay must match Turn 1 pool prefix")
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
