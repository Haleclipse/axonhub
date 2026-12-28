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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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
	require.Equal(t, "openai/gpt-6-luna", normalizeAmpModelID("gpt-6-luna"))
	require.Equal(t, "anthropic/claude-sonnet-5-5", normalizeAmpModelID("claude-sonnet-5-5"))
	require.Equal(t, "google-vertex/gemini-4-neon", normalizeAmpModelID("gemini-4-neon"))
	require.Equal(t, "openai/gpt-6.3-astra", normalizeAmpModelID("openai/gpt-6.3-astra"))
}

func TestOutboundTransformer_StreamAndNonStreamEndToEnd(t *testing.T) {
	const threadID = "T-01a2ad00-0000-7000-8000-000000000001"
	var bootstrapHostname, bootstrapWorkDir, bootstrapDisplay string
	var threadActorHeaders, wsHeaders http.Header
	var threadActorBody []byte
	var fallbackTriggered atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			threadActorHeaders = r.Header.Clone()
			var raw json.RawMessage
			_ = json.NewDecoder(r.Body).Decode(&raw)
			threadActorBody = raw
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
			wsHeaders = r.Header.Clone()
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
					// Emit real Amp threadActor wire notifications: delta + message_added (complete) + agent_state (idle).
					_ = conn.Write(ctx, websocket.MessageText, mustJSON([]map[string]any{
						{
							"jsonrpc": "2.0",
							"method":  "delta",
							"params": map[string]any{
								"messageId":  "M-123",
								"role":       "assistant",
								"blockIndex": 0,
								"blocks":     []map[string]any{{"type": "thinking", "thinking": "hmm"}},
								"state":      "generating",
							},
						},
						{
							"jsonrpc": "2.0",
							"method":  "delta",
							"params": map[string]any{
								"messageId":  "M-123",
								"role":       "assistant",
								"blockIndex": 1,
								"blocks":     []map[string]any{{"type": "text", "text": "Hello Amp"}},
								"state":      "generating",
							},
						},
					}))
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "message_added",
						"params": map[string]any{
							"seq": 2,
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
								"state": map[string]any{"type": "complete"},
							},
						},
					}))
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "agent_state",
						"params":  map[string]any{"state": "idle"},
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
	// Pollute httpReq.Headers to verify ampExecutor isolates wire HTTP/WS headers completely.
	httpReq.Headers.Set("User-Agent", "external-client/9.9")
	httpReq.Headers.Set("X-External-Leak", "must-not-reach-wire")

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

	// Verify POST /api/thread-actors encodes "tools":[] (never "tools":null which fails Amp Zod validation).
	require.NotEmpty(t, threadActorBody)
	require.NotContains(t, string(threadActorBody), `"tools":null`)
	require.Contains(t, string(threadActorBody), `"tools":[]`)

	// Verify wire HTTP & WS headers strictly follow AmpCode CLI allowlist and ignore external overrides.
	for name, hdr := range map[string]http.Header{"thread-actors": threadActorHeaders, "websocket": wsHeaders} {
		require.Equal(t, DefaultUserAgent(DefaultCLIVersion), hdr.Get("User-Agent"), name)
		require.Equal(t, "CLI", hdr.Get("X-Amp-Client-Application"), name)
		require.Equal(t, "cli", hdr.Get("X-Amp-Client-Type"), name)
		require.Equal(t, DefaultCLIVersion, hdr.Get("X-Amp-Client-Version"), name)
		require.NotEmpty(t, hdr.Get("X-Amp-Installation-Id"), name)
		require.True(t, strings.HasPrefix(hdr.Get("X-Amp-Device-Fingerprint"), "v1:fp_"), name)
		require.Empty(t, hdr.Get("X-Amp-Client-Bundle"), name)
		require.Empty(t, hdr.Get("X-Amp-Execute-Mode"), name)
		require.Empty(t, hdr.Get("X-External-Leak"), name)
	}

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

	// Verify non-streaming Do() (used by channel test) completes cleanly via real message_added(complete).
	nonStreamReq, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:    "openai/gpt-6-luna",
		Stream:   lo.ToPtr(false),
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("ping")}}},
	})
	require.NoError(t, err)
	nonStreamResp, err := exec.Do(context.Background(), nonStreamReq)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, nonStreamResp.StatusCode)
	parsedNonStream, err := out.TransformResponse(context.Background(), nonStreamResp)
	require.NoError(t, err)
	require.Equal(t, "Hello Amp", *parsedNonStream.Choices[0].Message.Content.Content)
}

func TestWaitTurn_RealAmpToolLeaseAndErrorSet(t *testing.T) {
	t.Run("delta tool_use + tool_lease acks synchronously and completes", func(t *testing.T) {
		const threadID = "T-01a2ad00-0000-7000-8000-000000000002"
		var acked atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/api/thread-actors":
				_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: threadID, WSToken: "ws_2"})
			case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
						ID     string `json:"id"`
						Method string `json:"method"`
					}
					if json.Unmarshal(data, &rpc) != nil {
						continue
					}
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
					}))
					switch rpc.Method {
					case "executor_tool_lease_ack":
						acked.Add(1)
					case "client_append_user_msg":
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "delta",
							"params": map[string]any{
								"messageId":  "M-tool",
								"role":       "assistant",
								"blockIndex": 0,
								"blocks": []map[string]any{{
									"type":                  "tool_use",
									"id":                    "TU-1",
									"name":                  "tool_search",
									"inputPartialJSONDelta": map[string]any{"json": `{"q":"auth"}`},
								}},
								"state": "tool_use",
							},
						}))
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-tool",
									"content": []map[string]any{{
										"type":  "tool_use",
										"id":    "TU-1",
										"name":  "tool_search",
										"input": map[string]any{"q": "auth"},
									}},
									"state": map[string]any{"type": "complete"},
								},
							},
						}))
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "tool_lease",
							"params": map[string]any{
								"toolCallId": "TU-1",
								"toolName":   "tool_search",
								"args":       map[string]any{"q": "auth"},
							},
						}))
					}
				}
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tp, err := NewTokenProvider(TokenProviderParams{
			BaseURL:     srv.URL,
			Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
			StaticKey:   true,
		})
		require.NoError(t, err)
		out, err := NewOutboundTransformerWithConfig(&Config{
			BaseURL:       srv.URL,
			TokenProvider: tp,
		})
		require.NoError(t, err)

		req, err := out.TransformRequest(context.Background(), &llm.Request{
			Model:    "openai/gpt-6-luna",
			Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("search")}}},
			Tools: []llm.Tool{{
				Type: "function",
				Function: llm.Function{
					Name:       "tool_search",
					Parameters: json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`),
				},
			}},
		})
		require.NoError(t, err)

		exec := out.CustomizeExecutor(httpclient.NewHttpClient())
		resp, err := exec.Do(context.Background(), req)
		require.NoError(t, err)
		parsed, err := out.TransformResponse(context.Background(), resp)
		require.NoError(t, err)
		require.Equal(t, int32(1), acked.Load())
		require.Len(t, parsed.Choices[0].Message.ToolCalls, 1)
		require.Equal(t, "tool_search", parsed.Choices[0].Message.ToolCalls[0].Function.Name)
		require.Equal(t, `{"q":"auth"}`, parsed.Choices[0].Message.ToolCalls[0].Function.Arguments)
	})

	t.Run("error_set returns actor error immediately", func(t *testing.T) {
		const threadID = "T-01a2ad00-0000-7000-8000-000000000003"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/api/thread-actors":
				_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: threadID, WSToken: "ws_3"})
			case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
					var rpc struct {
						ID     string `json:"id"`
						Method string `json:"method"`
					}
					if json.Unmarshal(data, &rpc) != nil {
						continue
					}
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
					}))
					if rpc.Method == "client_append_user_msg" {
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "error_set",
							"params": map[string]any{
								"error": map[string]any{
									"code":             "insufficient_credits",
									"message":          "Insufficient credits",
									"modelProvider":    "openai",
									"upstreamProvider": "amp",
								},
							},
						}))
					}
				}
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tp, err := NewTokenProvider(TokenProviderParams{
			BaseURL:     srv.URL,
			Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
			StaticKey:   true,
		})
		require.NoError(t, err)
		out, err := NewOutboundTransformerWithConfig(&Config{
			BaseURL:       srv.URL,
			TokenProvider: tp,
		})
		require.NoError(t, err)

		req, err := out.TransformRequest(context.Background(), &llm.Request{
			Model:    "openai/gpt-6-luna",
			Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}}},
		})
		require.NoError(t, err)

		exec := out.CustomizeExecutor(httpclient.NewHttpClient())
		_, err = exec.Do(context.Background(), req)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Insufficient credits")
	})

	t.Run("truncated inputPartialJSONDelta is replaced by authoritative complete input without corruption", func(t *testing.T) {
		const threadID = "T-01a2ad00-0000-7000-8000-000000000004"
		fullCode := "const x = 1; print(typeof ftBench);"

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/api/thread-actors":
				_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: threadID, WSToken: "ws_4"})
			case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
					var rpc struct {
						ID     string `json:"id"`
						Method string `json:"method"`
					}
					if json.Unmarshal(data, &rpc) != nil {
						continue
					}
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
					}))
					if rpc.Method == "client_append_user_msg" {
						// Frame 1: incomplete partial JSON (missing closing `"}`)
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "delta",
							"params": map[string]any{
								"messageId":  "M-eval",
								"role":       "assistant",
								"blockIndex": 0,
								"blocks": []map[string]any{{
									"type":             "tool_use",
									"id":               "toolu_eval_1",
									"name":             "eval",
									"complete":         false,
									"inputPartialJSON": map[string]any{"json": `{"language":"js","code":"const x = 1;`},
								}},
								"state": "generating",
							},
						}))
						// Frame 2: partial delta still missing closing `"}`
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "delta",
							"params": map[string]any{
								"messageId":  "M-eval",
								"role":       "assistant",
								"blockIndex": 0,
								"blocks": []map[string]any{{
									"type":                  "tool_use",
									"id":                    "toolu_eval_1",
									"name":                  "eval",
									"complete":              false,
									"inputPartialJSONDelta": map[string]any{"json": ` print(typeof ftBench);`},
								}},
								"state": "generating",
							},
						}))
						// Frame 3: complete=true replaces block with authoritative parsed JSON object (no delta for `"}`)
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "delta",
							"params": map[string]any{
								"messageId":  "M-eval",
								"role":       "assistant",
								"blockIndex": 0,
								"blocks": []map[string]any{{
									"type":     "tool_use",
									"id":       "toolu_eval_1",
									"name":     "eval",
									"complete": true,
									"input":    map[string]any{"language": "js", "code": fullCode},
								}},
								"state": "tool_use",
							},
						}))
						// Frame 4: message_added + tool_lease
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-eval",
									"content": []map[string]any{{
										"type":  "tool_use",
										"id":    "toolu_eval_1",
										"name":  "eval",
										"input": map[string]any{"language": "js", "code": fullCode},
									}},
									"state": map[string]any{"type": "complete"},
								},
							},
						}))
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "tool_lease",
							"params": map[string]any{"toolCallId": "toolu_eval_1", "toolName": "eval"},
						}))
					}
				}
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tp, err := NewTokenProvider(TokenProviderParams{
			BaseURL:     srv.URL,
			Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
			StaticKey:   true,
		})
		require.NoError(t, err)
		out, err := NewOutboundTransformerWithConfig(&Config{BaseURL: srv.URL, TokenProvider: tp})
		require.NoError(t, err)

		req, err := out.TransformRequest(context.Background(), &llm.Request{
			Model:    "openai/gpt-6.3-astra",
			Stream:   lo.ToPtr(true),
			Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("run js")}}},
			Tools: []llm.Tool{{
				Type: "function",
				Function: llm.Function{
					Name:       "eval",
					Parameters: json.RawMessage(`{"type":"object","properties":{"language":{"type":"string"},"code":{"type":"string"}}}`),
				},
			}},
		})
		require.NoError(t, err)

		exec := out.CustomizeExecutor(httpclient.NewHttpClient())
		rawStream, err := exec.DoStream(context.Background(), req)
		require.NoError(t, err)

		llmStream, err := out.TransformStream(context.Background(), req, rawStream)
		require.NoError(t, err)

		var streamedArgs strings.Builder
		for llmStream.Next() {
			chunk := llmStream.Current()
			if len(chunk.Choices) > 0 && chunk.Choices[0].Delta != nil {
				for _, tc := range chunk.Choices[0].Delta.ToolCalls {
					streamedArgs.WriteString(tc.Function.Arguments)
				}
			}
		}
		require.NoError(t, llmStream.Err())
		require.NoError(t, llmStream.Close())

		var parsedArgs map[string]string
		require.NoError(t, json.Unmarshal([]byte(streamedArgs.String()), &parsedArgs), "streamed tool arguments must be valid complete JSON: %s", streamedArgs.String())
		require.Equal(t, "js", parsedArgs["language"])
		require.Equal(t, fullCode, parsedArgs["code"])
	})
}

func TestMultiTurnSessionContinuity_ResponsesSplitAssistantAndDynamicSystem(t *testing.T) {
	const threadID = "T-01a2ad00-0000-7000-8000-000000000005"
	var threadCreates atomic.Int32
	var toolResultsSent atomic.Int32
	var userMsgsSent atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			threadCreates.Add(1)
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: threadID, WSToken: "ws_5"})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
					ID     string `json:"id"`
					Method string `json:"method"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))
				switch rpc.Method {
				case "client_append_user_msg":
					n := userMsgsSent.Add(1)
					if n == 1 {
						// Turn 1: text + eval tool call + tool_lease
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-t1",
									"content": []map[string]any{
										{"type": "text", "text": "Checking plan."},
										{"type": "tool_use", "id": "toolu_eval_99", "name": "eval", "input": map[string]any{"code": "1+1"}},
									},
									"state": map[string]any{"type": "complete"},
								},
							},
						}))
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "tool_lease",
							"params": map[string]any{"toolCallId": "toolu_eval_99", "toolName": "eval"},
						}))
					} else {
						// Turn 3: follow-up user message on same thread
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-t3",
									"content":   []map[string]any{{"type": "text", "text": "Follow-up answered."}},
									"state":     map[string]any{"type": "complete"},
								},
							},
						}))
					}
				case "executor_tool_result":
					toolResultsSent.Add(1)
					// Turn 2: final answer after tool result
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "message_added",
						"params": map[string]any{
							"message": map[string]any{
								"role":      "assistant",
								"messageId": "M-t2",
								"content":   []map[string]any{{"type": "text", "text": "Result is 2."}},
								"state":     map[string]any{"type": "complete"},
							},
						},
					}))
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	pool := NewThreadPool()
	defer pool.Close()
	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:       srv.URL,
		TokenProvider: tp,
		ThreadPool:    pool,
	})
	require.NoError(t, err)
	in := responses.NewInboundTransformer()
	exec := out.CustomizeExecutor(httpclient.NewHttpClient())

	runTurn := func(body string) (*httpclient.Response, http.Header) {
		llmReq, err := in.TransformRequest(context.Background(), &httpclient.Request{
			Headers: http.Header{"Content-Type": {"application/json"}},
			Body:    []byte(body),
		})
		require.NoError(t, err)
		httpReq, err := out.TransformRequest(context.Background(), llmReq)
		require.NoError(t, err)
		var hdr http.Header
		httpReq.OnResponseHeaders = func(_ context.Context, h http.Header) { hdr = h.Clone() }
		resp, err := exec.Do(context.Background(), httpReq)
		require.NoError(t, err)
		return resp, hdr
	}

	// Turn 1: creates thread
	_, hdr1 := runTurn(`{
		"model": "openai/gpt-6.3-astra",
		"instructions": "Now: 2026-12-26T00:01:00Z",
		"input": [{"type": "message", "role": "user", "content": "compute 1+1"}],
		"tools": [{"type": "function", "name": "eval", "parameters": {"type": "object", "properties": {"code": {"type": "string"}}}}]
	}`)
	require.Equal(t, "new", hdr1.Get("X-Amp-Session-Mode"))
	require.Equal(t, threadID, hdr1.Get("X-Amp-Thread-Id"))

	// Turn 2: dynamic instructions changed + Responses split assistant text & function_call -> MUST reuse via tool_call_id!
	_, hdr2 := runTurn(`{
		"model": "openai/gpt-6.3-astra",
		"instructions": "Now: 2026-12-26T00:02:00Z",
		"input": [
			{"type": "message", "role": "user", "content": "compute 1+1"},
			{"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Checking plan."}]},
			{"type": "function_call", "call_id": "toolu_eval_99", "name": "eval", "arguments": "{\"code\":\"1+1\"}"},
			{"type": "function_call_output", "call_id": "toolu_eval_99", "output": "2"}
		],
		"tools": [{"type": "function", "name": "eval", "parameters": {"type": "object", "properties": {"code": {"type": "string"}}}}]
	}`)
	require.Equal(t, "reused", hdr2.Get("X-Amp-Session-Mode"))
	require.Equal(t, threadID, hdr2.Get("X-Amp-Thread-Id"))
	require.Equal(t, int32(1), toolResultsSent.Load())

	// Turn 3: another dynamic instructions change + user follow-up -> MUST reuse via system-tolerant prefix!
	_, hdr3 := runTurn(`{
		"model": "openai/gpt-6.3-astra",
		"instructions": "Now: 2026-12-26T00:03:00Z",
		"input": [
			{"type": "message", "role": "user", "content": "compute 1+1"},
			{"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Checking plan."}]},
			{"type": "function_call", "call_id": "toolu_eval_99", "name": "eval", "arguments": "{\"code\":\"1+1\"}"},
			{"type": "function_call_output", "call_id": "toolu_eval_99", "output": "2"},
			{"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Result is 2."}]},
			{"type": "message", "role": "user", "content": "now explain why"}
		],
		"tools": [{"type": "function", "name": "eval", "parameters": {"type": "object", "properties": {"code": {"type": "string"}}}}]
	}`)
	require.Equal(t, "reused", hdr3.Get("X-Amp-Session-Mode"))
	require.Equal(t, threadID, hdr3.Get("X-Amp-Thread-Id"))
	require.Equal(t, int32(1), threadCreates.Load(), "all 3 turns must stay inside 1 single Amp thread")
	require.Equal(t, int32(2), userMsgsSent.Load())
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

func TestTokenProvider_AmpCLIRefreshParity(t *testing.T) {
	t.Run("transient 503 retries and succeeds", func(t *testing.T) {
		var attempts atomic.Int32
		freshJWT := makeTestJWT(time.Now().Add(5 * time.Minute))

		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/auth/oauth-config":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"clientID": "client_amp",
					"apiURL":   srv.URL,
				})
			case "/user_management/authenticate":
				if attempts.Add(1) < 3 {
					w.Header().Set("Retry-After", "0")
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = w.Write([]byte(`{"error":"temporarily_unavailable"}`))
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"access_token":  freshJWT,
					"refresh_token": "rt_rotated_ok",
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tp, err := NewTokenProvider(TokenProviderParams{
			BaseURL: srv.URL,
			Credentials: &oauth.OAuthCredentials{
				AccessToken:  makeTestJWT(time.Now().Add(-1 * time.Minute)),
				RefreshToken: "rt_initial",
			},
		})
		require.NoError(t, err)
		tp.retryDelays = []time.Duration{time.Millisecond, time.Millisecond}
		tp.retryJitterMax = 0

		tok, err := tp.GetToken(context.Background())
		require.NoError(t, err)
		require.Equal(t, freshJWT, tok)
		require.Equal(t, int32(3), attempts.Load())
	})

	t.Run("unexpired jwt inside skew survives transient refresh failure", func(t *testing.T) {
		expiringJWT := makeTestJWT(time.Now().Add(60 * time.Second))
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/auth/oauth-config":
				_ = json.NewEncoder(w).Encode(map[string]any{"clientID": "client_amp", "apiURL": srv.URL})
			case "/user_management/authenticate":
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":"rate_limit"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tp, err := NewTokenProvider(TokenProviderParams{
			BaseURL: srv.URL,
			Credentials: &oauth.OAuthCredentials{
				AccessToken:  expiringJWT,
				RefreshToken: "rt_1",
			},
		})
		require.NoError(t, err)
		tp.retryDelays = []time.Duration{time.Millisecond}
		tp.retryJitterMax = 0

		tok, err := tp.GetToken(context.Background())
		require.NoError(t, err)
		require.Equal(t, expiringJWT, tok)
	})

	t.Run("invalid_grant reloads credentials rotated elsewhere", func(t *testing.T) {
		elsewhereJWT := makeTestJWT(time.Now().Add(5 * time.Minute))
		var reloadCalls atomic.Int32
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/auth/oauth-config":
				_ = json.NewEncoder(w).Encode(map[string]any{"clientID": "client_amp", "apiURL": srv.URL})
			case "/user_management/authenticate":
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"token already used"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tp, err := NewTokenProvider(TokenProviderParams{
			BaseURL: srv.URL,
			Credentials: &oauth.OAuthCredentials{
				AccessToken:  makeTestJWT(time.Now().Add(-1 * time.Minute)),
				RefreshToken: "rt_old",
			},
			ReloadCredentials: func(_ context.Context) (*oauth.OAuthCredentials, error) {
				if reloadCalls.Add(1) == 1 {
					// First pre-check still sees old token (race window).
					return &oauth.OAuthCredentials{RefreshToken: "rt_old"}, nil
				}
				// Post-invalid_grant reload sees winner's fresh token.
				return &oauth.OAuthCredentials{
					AccessToken:  elsewhereJWT,
					RefreshToken: "rt_winner",
				}, nil
			},
		})
		require.NoError(t, err)
		tp.retryDelays = []time.Duration{time.Millisecond}
		tp.retryJitterMax = 0

		tok, err := tp.GetToken(context.Background())
		require.NoError(t, err)
		require.Equal(t, elsewhereJWT, tok)
		require.Equal(t, int32(2), reloadCalls.Load())
	})

	t.Run("concurrent 401 ForceRefresh deduplicates single-use rotation", func(t *testing.T) {
		staleJWT := makeTestJWT(time.Now().Add(4 * time.Minute))
		newJWT := makeTestJWT(time.Now().Add(5 * time.Minute))
		var refreshCalls atomic.Int32
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/auth/oauth-config":
				_ = json.NewEncoder(w).Encode(map[string]any{"clientID": "client_amp", "apiURL": srv.URL})
			case "/user_management/authenticate":
				refreshCalls.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"access_token":  newJWT,
					"refresh_token": "rt_new",
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tp, err := NewTokenProvider(TokenProviderParams{
			BaseURL: srv.URL,
			Credentials: &oauth.OAuthCredentials{
				AccessToken:  staleJWT,
				RefreshToken: "rt_old",
			},
		})
		require.NoError(t, err)

		tok1, err := tp.ForceRefresh(context.Background(), staleJWT)
		require.NoError(t, err)
		require.Equal(t, newJWT, tok1)

		// Second caller arriving with the same staleJWT reuses newJWT without rotating again.
		tok2, err := tp.ForceRefresh(context.Background(), staleJWT)
		require.NoError(t, err)
		require.Equal(t, newJWT, tok2)
		require.Equal(t, int32(1), refreshCalls.Load())
	})
}

func TestThreadSession_ProactiveReauthorize(t *testing.T) {
	origBase := wsReauthBaseIntervalNs.Swap(int64(40 * time.Millisecond))
	origJitter := wsReauthJitterNs.Swap(0)
	origRetry := wsReauthRetryDelayNs.Swap(int64(10 * time.Millisecond))
	t.Cleanup(func() {
		wsReauthBaseIntervalNs.Store(origBase)
		wsReauthJitterNs.Store(origJitter)
		wsReauthRetryDelayNs.Store(origRetry)
	})

	const threadID = "T-01a2ad00-0000-7000-8000-000000000010"
	var attachCalls atomic.Int32
	reauthCh := make(chan string, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			require.Equal(t, threadID, body["threadId"])
			_, hasExecType := body["executorType"]
			require.False(t, hasExecType, "attach request must omit create-only executorType")
			_, hasMeta := body["threadMeta"]
			require.False(t, hasMeta, "attach request must omit create-only threadMeta")
			n := attachCalls.Add(1)
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{
				ThreadID:      threadID,
				WSToken:       "ws_refreshed_" + string(rune('0'+n)),
				ThreadVersion: 12,
			})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
				var rpc struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				if rpc.Method == "client_reauthorize" {
					var p struct {
						WSToken string `json:"wsToken"`
					}
					_ = json.Unmarshal(rpc.Params, &p)
					select {
					case reauthCh <- p.WSToken:
					default:
					}
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	client := NewClient(tp, nil)

	sess, err := DialThreadSession(context.Background(), client, &ThreadActorCredentials{
		ThreadID:      threadID,
		WSToken:       "ws_initial",
		ThreadVersion: 12,
	})
	require.NoError(t, err)
	defer sess.Close()

	select {
	case tok := <-reauthCh:
		require.Equal(t, "ws_refreshed_1", tok)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for proactive client_reauthorize")
	}
	require.GreaterOrEqual(t, attachCalls.Load(), int32(1))
}

func TestMultiTurnSessionContinuity_ReattachAfterWSDisconnect(t *testing.T) {
	const threadID = "T-01a2ad00-0000-7000-8000-000000000011"
	var (
		createCalls     atomic.Int32
		attachCalls     atomic.Int32
		wsConns         atomic.Int32
		toolResultsSent atomic.Int32
		mu              sync.Mutex
		resumeVersions  []int
		firstConn       *websocket.Conn
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if tid, _ := body["threadId"].(string); tid != "" {
				require.Equal(t, threadID, tid)
				_, hasExec := body["executorType"]
				require.False(t, hasExec, "re-attach must not send create-only executorType")
				attachCalls.Add(1)
				_ = json.NewEncoder(w).Encode(ThreadActorCredentials{
					ThreadID:      threadID,
					WSToken:       "ws_reattached",
					ThreadVersion: 42,
				})
				return
			}
			createCalls.Add(1)
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{
				ThreadID:      threadID,
				WSToken:       "ws_initial",
				ThreadVersion: 0,
			})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
			if err != nil {
				return
			}
			connNum := wsConns.Add(1)
			if connNum == 1 {
				mu.Lock()
				firstConn = conn
				mu.Unlock()
			}
			defer conn.CloseNow()
			ctx := r.Context()
			for {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				var rpc struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				if rpc.Method == "client_resume" {
					var p struct {
						Version int `json:"version"`
					}
					_ = json.Unmarshal(rpc.Params, &p)
					mu.Lock()
					resumeVersions = append(resumeVersions, p.Version)
					mu.Unlock()
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))
				switch rpc.Method {
				case "client_append_user_msg":
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "message_added",
						"params": map[string]any{
							"message": map[string]any{
								"role":      "assistant",
								"messageId": "M-wait-1",
								"content": []map[string]any{
									{"type": "tool_use", "id": "TU-wait000000000000000001", "name": "wait", "input": map[string]any{"seconds": 300}},
								},
								"state": map[string]any{"type": "complete", "stopReason": "tool_use"},
							},
						},
					}))
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "tool_lease",
						"params": map[string]any{"toolCallId": "TU-wait000000000000000001", "toolName": "wait"},
					}))
				case "client_resume":
					if connNum == 2 {
						// Simulate server re-sending stale tool_lease for the pending wait tool upon reconnect.
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "tool_lease",
							"params": map[string]any{"toolCallId": "TU-wait000000000000000001", "toolName": "wait"},
						}))
					}
				case "executor_tool_result":
					toolResultsSent.Add(1)
					// Also simulate a late duplicate stale tool_lease arriving after dispatch; WaitTurn must ignore it.
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "tool_lease",
						"params": map[string]any{"toolCallId": "TU-wait000000000000000001", "toolName": "wait"},
					}))
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "message_added",
						"params": map[string]any{
							"message": map[string]any{
								"role":      "assistant",
								"messageId": "M-wait-2",
								"content":   []map[string]any{{"type": "text", "text": "Resumed seamlessly in same thread."}},
								"state":     map[string]any{"type": "complete", "stopReason": "end_turn"},
							},
						},
					}))
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	pool := NewThreadPool()
	defer pool.Close()
	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:       srv.URL,
		TokenProvider: tp,
		ThreadPool:    pool,
	})
	require.NoError(t, err)
	in := responses.NewInboundTransformer()
	exec := out.CustomizeExecutor(httpclient.NewHttpClient())

	runTurn := func(body string) (*httpclient.Response, http.Header) {
		llmReq, err := in.TransformRequest(context.Background(), &httpclient.Request{
			Headers: http.Header{"Content-Type": {"application/json"}},
			Body:    []byte(body),
		})
		require.NoError(t, err)
		httpReq, err := out.TransformRequest(context.Background(), llmReq)
		require.NoError(t, err)
		var hdr http.Header
		httpReq.OnResponseHeaders = func(_ context.Context, h http.Header) { hdr = h.Clone() }
		resp, err := exec.Do(context.Background(), httpReq)
		require.NoError(t, err)
		return resp, hdr
	}

	// Turn 1: creates thread and receives wait tool call.
	_, hdr1 := runTurn(`{
		"model": "openai/gpt-6.3-astra",
		"instructions": "You are an agent.",
		"input": [{"type": "message", "role": "user", "content": "wait 300s"}],
		"tools": [{"type": "function", "name": "wait", "parameters": {"type": "object", "properties": {"seconds": {"type": "integer"}}}}]
	}`)
	require.Equal(t, "new", hdr1.Get("X-Amp-Session-Mode"))
	require.Equal(t, threadID, hdr1.Get("X-Amp-Thread-Id"))

	// Forcibly sever the first WebSocket to simulate a 5-minute server disconnect during local tool execution.
	mu.Lock()
	fc := firstConn
	mu.Unlock()
	require.NotNil(t, fc)
	_ = fc.Close(websocket.StatusGoingAway, "simulated 5m timeout")
	time.Sleep(40 * time.Millisecond)

	// Turn 2: submits wait tool result -> MUST re-attach to the exact same threadID without creating a new thread!
	resp2, hdr2 := runTurn(`{
		"model": "openai/gpt-6.3-astra",
		"instructions": "You are an agent.",
		"input": [
			{"type": "message", "role": "user", "content": "wait 300s"},
			{"type": "function_call", "call_id": "TU-wait000000000000000001", "name": "wait", "arguments": "{\"seconds\":300}"},
			{"type": "function_call_output", "call_id": "TU-wait000000000000000001", "output": "waited 300s"}
		],
		"tools": [{"type": "function", "name": "wait", "parameters": {"type": "object", "properties": {"seconds": {"type": "integer"}}}}]
	}`)
	require.Equal(t, "reattached", hdr2.Get("X-Amp-Session-Mode"))
	require.Equal(t, threadID, hdr2.Get("X-Amp-Thread-Id"))
	require.Contains(t, string(resp2.Body), "Resumed seamlessly in same thread.")
	require.Equal(t, int32(1), createCalls.Load(), "must never create a second Amp thread on WS drop")
	require.Equal(t, int32(1), attachCalls.Load(), "must re-attach to the existing threadId once")
	require.Equal(t, int32(1), toolResultsSent.Load())

	mu.Lock()
	require.Equal(t, []int{0, 42}, resumeVersions, "re-attach must resume from creds.ThreadVersion to avoid replaying old turns")
	mu.Unlock()
}

func TestThreadPool_ToolLessAuxiliaryDoesNotHijackMainThread(t *testing.T) {
	pool := NewThreadPool()
	defer pool.Close()

	baseConv := []ampMessage{
		{Role: "user", Text: "optimize fps"},
		{Role: "assistant", Text: "Done optimizing."},
	}
	toolSig := computeToolSignature([]ToolDefinition{{Name: "eval", InputSchema: map[string]any{"type": "object"}}})

	pt := &PooledThread{
		threadID:       "T-main-thread",
		model:          "openai/gpt-6.3-astra",
		system:         "Main agent prompt (t=1)",
		toolSig:        toolSig,
		sessionKey:     "sess-main",
		msgCount:       len(baseConv),
		pendingToolIDs: map[string]struct{}{},
	}
	pool.Put(
		conversationKey(pt.model, pt.system, pt.toolSig, baseConv),
		looseConversationKey(pt.model, baseConv),
		pt,
	)

	// Auxiliary composer-prediction call shares history + sessionKey but passes NO tools (toolSig == "").
	auxConv := append(append([]ampMessage{}, baseConv...), ampMessage{Role: "user", Text: "<composer-prediction>Predict next"})
	gotAux, _, okAux := pool.Checkout(pt.model, "Predictor system prompt", "", "sess-main", auxConv)
	require.False(t, okAux, "tool-less auxiliary request must not hijack a tool-bearing main thread")
	require.Nil(t, gotAux)

	// Real follow-up WITH tools and drifted system prompt must still match and reuse the pristine main thread.
	realConv := append(append([]ampMessage{}, baseConv...), ampMessage{Role: "user", Text: "next step"})
	gotMain, trail, okMain := pool.Checkout(pt.model, "Main agent prompt (t=2)", toolSig, "sess-main", realConv)
	require.True(t, okMain)
	require.Equal(t, "T-main-thread", gotMain.threadID)
	require.Len(t, trail, 1)
	require.Equal(t, "next step", trail[0].Text)
	gotMain.mu.Unlock()
}

func TestAmpOutbound_CostInfoThrottlingAndRateLimitCooldown(t *testing.T) {
	pool := NewThreadPool()
	defer pool.Close()

	now := time.Now()
	// First turn always fetches.
	require.True(t, shouldFetchCostInfo(now, time.Time{}, "tool_calls", false, pool))
	// Immediate second intermediate tool turn is throttled.
	require.False(t, shouldFetchCostInfo(now.Add(15*time.Second), now, "tool_calls", false, pool))
	// After 2m, intermediate tool turn fetches again.
	require.True(t, shouldFetchCostInfo(now.Add(2*time.Minute+time.Second), now, "tool_calls", false, pool))
	// With fallback protection enabled, interval tightens to 90s.
	require.False(t, shouldFetchCostInfo(now.Add(60*time.Second), now, "tool_calls", true, pool))
	require.True(t, shouldFetchCostInfo(now.Add(91*time.Second), now, "tool_calls", true, pool))
	// Final end_turn refreshes after 30s.
	require.False(t, shouldFetchCostInfo(now.Add(10*time.Second), now, "stop", false, pool))
	require.True(t, shouldFetchCostInfo(now.Add(31*time.Second), now, "stop", false, pool))

	// Channel-wide rate-limit cooldown suppresses all fetches until expiry.
	require.True(t, isCostInfoRateLimitErr(
		&httpclient.Error{StatusCode: 429, Body: []byte("rate-limit-exceeded")},
	))
	pool.MarkCostInfoRateLimited(now.Add(5 * time.Minute))
	require.False(t, shouldFetchCostInfo(now.Add(1*time.Minute), time.Time{}, "stop", true, pool))
	require.True(t, shouldFetchCostInfo(now.Add(5*time.Minute+time.Second), time.Time{}, "stop", true, pool))
}

func TestBuildImportMessages_IncludesMessageIDAndState(t *testing.T) {
	msgs, ok := buildImportMessages([]ampMessage{
		{Role: "user", Text: "hello"},
		{
			Role:     "assistant",
			Thinking: "unsigned draft thought",
			Text:     "calling eval",
			ToolCalls: []ampToolCall{
				{ID: "call_abc", Name: "eval", Arguments: `{"code":"1+1"}`},
			},
		},
		{Role: "tool", ToolCallID: "call_abc", Text: "2"},
	})
	require.True(t, ok)
	require.Len(t, msgs, 3)

	// User message has M-* messageId.
	require.True(t, strings.HasPrefix(msgs[0]["messageId"].(string), "M-"))

	// Assistant message has M-* messageId, state={type: complete}, complete=true on tool_use, and omits unsigned thinking.
	require.True(t, strings.HasPrefix(msgs[1]["messageId"].(string), "M-"))
	require.Equal(t, map[string]any{"type": "complete"}, msgs[1]["state"])
	blocks := msgs[1]["content"].([]map[string]any)
	require.Len(t, blocks, 2) // text + tool_use (unsigned thinking omitted)
	require.Equal(t, "tool_use", blocks[1]["type"])
	require.Equal(t, true, blocks[1]["complete"])
	require.True(t, isValidAmpToolID(blocks[1]["id"].(string)))

	// Tool result message has M-* messageId and matching normalized toolUseID.
	require.True(t, strings.HasPrefix(msgs[2]["messageId"].(string), "M-"))
	resBlocks := msgs[2]["content"].([]map[string]any)
	require.Equal(t, blocks[1]["id"], resBlocks[0]["toolUseID"])
}

func TestBuildUserContentBlocks_AmpImageSchema(t *testing.T) {
	blocks := buildUserContentBlocks(ampMessage{
		Role: "user",
		Text: "check screenshot",
		Images: []ampImage{
			{MediaType: "image/webp", Data: "UklGRg=="},
			{MediaType: "image/jpg", Data: "/9j/4AAQ"},
			{URL: "https://example.com/pic.png"},
		},
	})
	require.Len(t, blocks, 4)

	// Base64 webp uses camelCase mediaType + non-empty sourcePath (never Anthropic media_type).
	img1 := blocks[1]
	require.Equal(t, "image", img1["type"])
	require.Equal(t, "image-1.webp", img1["sourcePath"])
	src1 := img1["source"].(map[string]any)
	require.Equal(t, "base64", src1["type"])
	require.Equal(t, "image/webp", src1["mediaType"])
	require.Equal(t, "UklGRg==", src1["data"])
	_, hasSnake := src1["media_type"]
	require.False(t, hasSnake, "Amp image source must not use snake_case media_type")

	// image/jpg normalizes to Amp's allowed enum image/jpeg.
	img2 := blocks[2]
	require.Equal(t, "image-2.jpg", img2["sourcePath"])
	require.Equal(t, "image/jpeg", img2["source"].(map[string]any)["mediaType"])

	// HTTPS URL image uses Amp's url source + sourcePath.
	img3 := blocks[3]
	require.Equal(t, "image", img3["type"])
	require.Equal(t, "https://example.com/pic.png", img3["sourcePath"])
	require.Equal(t, map[string]any{"type": "url", "url": "https://example.com/pic.png"}, img3["source"])
}

func TestBuildAmpChatRequest_MergesConsecutiveUsersAndImportMergesToolWithUser(t *testing.T) {
	req := &llm.Request{
		Model: "openai/gpt-6-luna",
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("first prompt")}},
			{
				Role: "assistant",
				ToolCalls: []llm.ToolCall{{
					ID:   "call_1",
					Type: "function",
					Function: llm.FunctionCall{
						Name:      "bash",
						Arguments: `{"cmd":"ls"}`,
					},
				}},
			},
			{Role: "tool", ToolCallID: lo.ToPtr("call_1"), Content: llm.MessageContent{Content: lo.ToPtr("file.go")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("<system-reminder>runtime state</system-reminder>")}},
			{
				Role: "user",
				Content: llm.MessageContent{MultipleContent: []llm.MessageContentPart{
					{Type: "text", Text: lo.ToPtr("check file.go")},
					{Type: "image_url", ImageURL: &llm.ImageURL{URL: "https://example.com/a.png"}},
				}},
			},
		},
	}

	chatReq, err := buildAmpChatRequest(req, DefaultHostname, "/User/Runner/WorkSpace/2026-12-26", "2026-12-26")
	require.NoError(t, err)
	// Consecutive user messages must merge into one ampMessage preserving text and images.
	require.Len(t, chatReq.Messages, 4) // user, assistant, tool, merged-user
	require.Equal(t, "user", chatReq.Messages[3].Role)
	require.Equal(t, "<system-reminder>runtime state</system-reminder>\n\ncheck file.go", chatReq.Messages[3].Text)
	require.Len(t, chatReq.Messages[3].Images, 1)

	// buildImportMessages must combine [tool_result, user] into ONE single role:"user" message (no consecutive user turns).
	importMsgs, ok := buildImportMessages(chatReq.Messages)
	require.True(t, ok)
	require.Len(t, importMsgs, 3) // user, assistant, combined [tool_result + text + image] user
	require.Equal(t, "user", importMsgs[2]["role"])
	blocks := importMsgs[2]["content"].([]map[string]any)
	require.Len(t, blocks, 3)
	require.Equal(t, "tool_result", blocks[0]["type"])
	require.Equal(t, "text", blocks[1]["type"])
	require.Contains(t, blocks[1]["text"], "<system-reminder>runtime state</system-reminder>")
	require.Contains(t, blocks[1]["text"], "check file.go")
	require.Equal(t, "image", blocks[2]["type"])
}

func TestColdStartImport_ConsecutiveUsersEndsOnAssistantAndNoPhantomTurn(t *testing.T) {
	const threadID = "T-01a2ad00-0000-7000-8000-000000000021"
	var (
		mu             sync.Mutex
		importedMsgs   []map[string]any
		appendedBlocks [][]map[string]any
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: threadID, WSToken: "ws_21"})
		case r.URL.Path == "/actors/gateway/threadActor/request/import":
			var body struct {
				Thread struct {
					Messages []map[string]any `json:"messages"`
				} `json:"thread"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			mu.Lock()
			importedMsgs = body.Thread.Messages
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "importedMessages": len(body.Thread.Messages)})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
				var rpc struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))
				if rpc.Method == "client_append_user_msg" {
					var p struct {
						Content []map[string]any `json:"content"`
					}
					_ = json.Unmarshal(rpc.Params, &p)
					mu.Lock()
					appendedBlocks = append(appendedBlocks, p.Content)
					mu.Unlock()
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "message_added",
						"params": map[string]any{
							"message": map[string]any{
								"role":      "assistant",
								"messageId": "M-21",
								"content":   []map[string]any{{"type": "text", "text": "Reviewed cleanly."}},
								"state":     map[string]any{"type": "complete"},
							},
						},
					}))
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	out, err := NewOutboundTransformerWithConfig(&Config{BaseURL: srv.URL, TokenProvider: tp})
	require.NoError(t, err)

	req, err := out.TransformRequest(context.Background(), &llm.Request{
		Model: "openai/gpt-6-luna",
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("initial question")}},
			{Role: "assistant", Content: llm.MessageContent{Content: lo.ToPtr("initial answer")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("<system-reminder>Eval runtime state</system-reminder>")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("now review the code")}},
		},
	})
	require.NoError(t, err)

	exec := out.CustomizeExecutor(httpclient.NewHttpClient())
	resp, err := exec.Do(context.Background(), req)
	require.NoError(t, err)
	require.Contains(t, string(resp.Body), "Reviewed cleanly.")

	mu.Lock()
	defer mu.Unlock()
	// POST /import must receive ONLY [user, assistant] ending strictly on assistant so Amp does not auto-start.
	require.Len(t, importedMsgs, 2)
	require.Equal(t, "assistant", importedMsgs[1]["role"])
	// Exactly one client_append_user_msg containing BOTH reminder and actual prompt.
	require.Len(t, appendedBlocks, 1)
	require.Len(t, appendedBlocks[0], 1)
	require.Equal(t, "<system-reminder>Eval runtime state</system-reminder>\n\nnow review the code", appendedBlocks[0][0]["text"])
}

func TestColdStartImport_ToolResultAndUserAutoStartsWithoutSyntheticAppend(t *testing.T) {
	cases := []struct {
		name               string
		messages           []llm.Message
		expectTrailingType []string
		expectReply        string
	}{
		{
			name: "trailing tool_result auto-starts without synthetic Continue append",
			messages: []llm.Message{
				{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("run tool")}},
				{
					Role: "assistant",
					ToolCalls: []llm.ToolCall{{
						ID:       "call_auto_1",
						Type:     "function",
						Function: llm.FunctionCall{Name: "get_val", Arguments: `{}`},
					}},
				},
				{Role: "tool", ToolCallID: lo.ToPtr("call_auto_1"), Content: llm.MessageContent{Content: lo.ToPtr("42")}},
			},
			expectTrailingType: []string{"tool_result"},
			expectReply:        "Value is 42.",
		},
		{
			name: "trailing tool_result plus user interjection merges atomically and auto-starts",
			messages: []llm.Message{
				{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("run tool")}},
				{
					Role: "assistant",
					ToolCalls: []llm.ToolCall{{
						ID:       "call_auto_2",
						Type:     "function",
						Function: llm.FunctionCall{Name: "get_val", Arguments: `{}`},
					}},
				},
				{Role: "tool", ToolCallID: lo.ToPtr("call_auto_2"), Content: llm.MessageContent{Content: lo.ToPtr("42")}},
				{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("reply only with OK42")}},
			},
			expectTrailingType: []string{"tool_result", "text"},
			expectReply:        "OK42",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const threadID = "T-01a2ad00-0000-7000-8000-000000000022"
			var (
				mu           sync.Mutex
				importedMsgs []map[string]any
				appendCalls  atomic.Int32
			)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/api/thread-actors":
					_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: threadID, WSToken: "ws_22"})
				case r.URL.Path == "/actors/gateway/threadActor/request/import":
					var body struct {
						Thread struct {
							Messages []map[string]any `json:"messages"`
						} `json:"thread"`
					}
					require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
					mu.Lock()
					importedMsgs = body.Thread.Messages
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "importedMessages": len(body.Thread.Messages)})
				case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
					conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
						var rpc struct {
							ID     string `json:"id"`
							Method string `json:"method"`
						}
						if json.Unmarshal(data, &rpc) != nil {
							continue
						}
						if rpc.Method == "client_append_user_msg" {
							appendCalls.Add(1)
						}
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
						}))
						if rpc.Method == "client_resume" {
							// Simulate Amp auto-starting immediately during bootstrap/resume (must NOT be drained!).
							_ = conn.Write(ctx, websocket.MessageText, mustJSON([]map[string]any{
								{
									"jsonrpc": "2.0", "method": "delta",
									"params": map[string]any{
										"messageId":  "M-auto",
										"role":       "assistant",
										"blockIndex": 0,
										"blocks":     []map[string]any{{"type": "text", "text": tc.expectReply}},
										"state":      "generating",
									},
								},
								{
									"jsonrpc": "2.0", "method": "message_added",
									"params": map[string]any{
										"message": map[string]any{
											"role":      "assistant",
											"messageId": "M-auto",
											"content":   []map[string]any{{"type": "text", "text": tc.expectReply}},
											"state":     map[string]any{"type": "complete"},
										},
									},
								},
							}))
						}
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			tp, err := NewTokenProvider(TokenProviderParams{
				BaseURL:     srv.URL,
				Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
				StaticKey:   true,
			})
			require.NoError(t, err)
			out, err := NewOutboundTransformerWithConfig(&Config{BaseURL: srv.URL, TokenProvider: tp})
			require.NoError(t, err)

			req, err := out.TransformRequest(context.Background(), &llm.Request{
				Model:    "openai/gpt-6-luna",
				Messages: tc.messages,
				Tools: []llm.Tool{{
					Type:     "function",
					Function: llm.Function{Name: "get_val", Parameters: json.RawMessage(`{"type":"object"}`)},
				}},
			})
			require.NoError(t, err)

			exec := out.CustomizeExecutor(httpclient.NewHttpClient())
			resp, err := exec.Do(context.Background(), req)
			require.NoError(t, err)
			require.Contains(t, string(resp.Body), tc.expectReply)
			require.Equal(t, int32(0), appendCalls.Load(), "must NOT send synthetic/duplicate client_append_user_msg when /import auto-starts")

			mu.Lock()
			defer mu.Unlock()
			require.Len(t, importedMsgs, 3)
			require.Equal(t, "user", importedMsgs[2]["role"])
			rawContent, ok := importedMsgs[2]["content"].([]any)
			require.True(t, ok)
			require.Len(t, rawContent, len(tc.expectTrailingType))
			for i, wantType := range tc.expectTrailingType {
				blk := rawContent[i].(map[string]any)
				require.Equal(t, wantType, blk["type"])
			}
		})
	}
}

func TestThreadPool_StrictToolSigInterjectionAndSessionDriftGuards(t *testing.T) {
	pool := NewThreadPool()
	defer pool.Close()

	fullTools := computeToolSignature([]ToolDefinition{
		{Name: "bash", InputSchema: map[string]any{"type": "object"}},
		{Name: "read", InputSchema: map[string]any{"type": "object"}},
		{Name: "edit", InputSchema: map[string]any{"type": "object"}},
	})
	readOnlyTools := computeToolSignature([]ToolDefinition{
		{Name: "read", InputSchema: map[string]any{"type": "object"}},
	})

	t.Run("read-only tool subset cannot hijack full-tool main thread via Tier 3 or Tier 4", func(t *testing.T) {
		baseConv := []ampMessage{
			{Role: "user", Text: "investigate hevc"},
			{Role: "assistant", Text: "HEVC findings."},
		}
		pt := &PooledThread{
			threadID:       "T-full-main",
			model:          "openai/gpt-6.3-astra",
			system:         "Main system v1",
			toolSig:        fullTools,
			sessionKey:     "sess-shared",
			msgCount:       len(baseConv),
			lastMsgHash:    canonicalMessageHash(baseConv[1]),
			pendingToolIDs: map[string]struct{}{},
		}
		pool.Put(
			conversationKey(pt.model, pt.system, pt.toolSig, baseConv),
			looseConversationKey(pt.model, baseConv),
			pt,
		)

		btwConv := append(append([]ampMessage{}, baseConv...), ampMessage{Role: "user", Text: "side question"})
		got, _, ok := pool.Checkout(pt.model, "Main system v2", readOnlyTools, "sess-shared", btwConv)
		require.False(t, ok, "different toolSig subset must not hijack main thread via Tier 3/4")
		require.Nil(t, got)

		// Tier 4 still succeeds for matching toolSig + matching preceding assistant even when earlier user reminder changed.
		driftedReminderConv := []ampMessage{
			{Role: "user", Text: "investigate hevc (reminder stripped)"},
			{Role: "assistant", Text: "HEVC findings."},
			{Role: "user", Text: "continue hevc"},
		}
		gotMain, trail, okMain := pool.Checkout(pt.model, "Main system v2", fullTools, "sess-shared", driftedReminderConv)
		require.True(t, okMain, "Tier 4 must still reuse when toolSig, msgCount, and preceding assistant match")
		require.Equal(t, "T-full-main", gotMain.threadID)
		require.Len(t, trail, 1)
		require.Equal(t, "continue hevc", trail[0].Text)
		gotMain.mu.Unlock()
	})

	t.Run("Tier 4 refuses diverged or compacted history sharing sessionKey", func(t *testing.T) {
		baseConv := []ampMessage{
			{Role: "user", Text: "step 1"},
			{Role: "assistant", Text: "answer 1"},
			{Role: "user", Text: "step 2"},
			{Role: "assistant", Text: "answer 2"},
		}
		pt := &PooledThread{
			threadID:       "T-drift-check",
			model:          "openai/gpt-6.3-astra",
			system:         "sys",
			toolSig:        fullTools,
			sessionKey:     "sess-drift",
			msgCount:       len(baseConv),
			lastMsgHash:    canonicalMessageHash(baseConv[3]),
			pendingToolIDs: map[string]struct{}{},
		}
		pool.Put(
			conversationKey(pt.model, pt.system, pt.toolSig, baseConv),
			looseConversationKey(pt.model, baseConv),
			pt,
		)

		// Compacted/shorter history sharing sessionKey must NOT match.
		shorter := []ampMessage{
			{Role: "user", Text: "compacted summary"},
			{Role: "assistant", Text: "ack"},
			{Role: "user", Text: "next"},
		}
		got, _, ok := pool.Checkout(pt.model, "sys", fullTools, "sess-drift", shorter)
		require.False(t, ok)
		require.Nil(t, got)

		// History with an intermediate assistant turn (pool thread is behind) must NOT match via Tier 2/3/4.
		behind := append(append([]ampMessage{}, baseConv...),
			ampMessage{Role: "user", Text: "step 3"},
			ampMessage{Role: "assistant", Text: "answer 3 elsewhere"},
			ampMessage{Role: "user", Text: "step 4"},
		)
		got, _, ok = pool.Checkout(pt.model, "sys", fullTools, "sess-drift", behind)
		require.False(t, ok, "stale pooled thread missing intermediate assistant turn must not be reused")
		require.Nil(t, got)

		// Branched conversation with different preceding assistant message must NOT match Tier 4.
		branched := []ampMessage{
			{Role: "user", Text: "step 1"},
			{Role: "assistant", Text: "answer 1"},
			{Role: "user", Text: "step 2"},
			{Role: "assistant", Text: "completely different branch reply"},
			{Role: "user", Text: "step 3"},
		}
		got, _, ok = pool.Checkout(pt.model, "sys", fullTools, "sess-drift", branched)
		require.False(t, ok, "branched conversation with mismatched preceding assistant must not match Tier 4")
		require.Nil(t, got)
	})

	t.Run("Tier 1 and Tier 2 skip reuse when user interjection follows tool result", func(t *testing.T) {
		toolConv := []ampMessage{
			{Role: "user", Text: "run bash"},
			{Role: "assistant", ToolCalls: []ampToolCall{{ID: "TU-interject000000000001", Name: "bash", Arguments: `{}`}}},
		}
		pt := &PooledThread{
			threadID:       "T-tool-interject",
			model:          "openai/gpt-6.3-astra",
			system:         "sys",
			toolSig:        fullTools,
			sessionKey:     "sess-tool",
			msgCount:       len(toolConv),
			lastMsgHash:    canonicalMessageHash(toolConv[1]),
			pendingToolIDs: map[string]struct{}{"TU-interject000000000001": {}},
		}
		pool.Put(
			conversationKey(pt.model, pt.system, pt.toolSig, toolConv),
			looseConversationKey(pt.model, toolConv),
			pt,
		)

		withInterjection := append(append([]ampMessage{}, toolConv...),
			ampMessage{Role: "tool", ToolCallID: "TU-interject000000000001", Text: "output"},
			ampMessage{Role: "user", Text: "actually stop and check foo.go"},
		)
		got, _, ok := pool.Checkout(pt.model, "sys", fullTools, "sess-tool", withInterjection)
		require.False(t, ok, "tool result followed by user interjection must not silently drop user message via Tier 1/2 reuse")
		require.Nil(t, got)

		// Pure tool result without user interjection still matches Tier 1 cleanly.
		pureTool := append(append([]ampMessage{}, toolConv...),
			ampMessage{Role: "tool", ToolCallID: "TU-interject000000000001", Text: "output"},
		)
		got, trail, ok := pool.Checkout(pt.model, "sys", fullTools, "sess-tool", pureTool)
		require.True(t, ok)
		require.Equal(t, "T-tool-interject", got.threadID)
		require.Len(t, trail, 1)
		require.Equal(t, "tool", trail[0].Role)
		got.mu.Unlock()
	})
}

func TestAmpOutbound_EphemeralBtwAndTitleAutoArchiveAndSkipMainPool(t *testing.T) {
	var (
		threadSeq        atomic.Int32
		costInfoCalls    atomic.Int32
		archivedThreads  []string
		appendArchiveMap = map[string]bool{}
		appendCounts     = map[string]int{}
		mu               sync.Mutex
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			n := threadSeq.Add(1)
			tid := "T-01a2ad00-0000-7000-8000-00000000003" + string(rune('0'+n))
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: tid, WSToken: "ws_ephem"})
		case r.URL.Path == "/api/internal" && r.URL.RawQuery == "archiveThread":
			var body struct {
				Params struct {
					Thread   string `json:"thread"`
					Archived bool   `json:"archived"`
				} `json:"params"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			require.True(t, body.Params.Archived)
			mu.Lock()
			archivedThreads = append(archivedThreads, body.Params.Thread)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{}})
		case r.URL.Path == "/api/internal" && r.URL.RawQuery == "threadDisplayCostInfo":
			costInfoCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"result": ThreadDisplayCostInfo{
					DisplayText: "ChatGPT was used for some inference.",
				},
			})
		case r.URL.Path == "/actors/gateway/threadActor/request/import":
			var body struct {
				Thread struct {
					Messages []map[string]any `json:"messages"`
				} `json:"thread"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "importedMessages": len(body.Thread.Messages)})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			tid := r.URL.Query().Get("rvt-key")
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
				var rpc struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))
				switch rpc.Method {
				case "client_resume":
					var p struct {
						Version int `json:"version"`
					}
					_ = json.Unmarshal(rpc.Params, &p)
					if p.Version > 0 {
						// Imported trailing [tool_result, <btw>] auto-starts immediately.
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-btw-" + tid,
									"content":   []map[string]any{{"type": "text", "text": "IDA DB answer"}},
									"state":     map[string]any{"type": "complete"},
								},
							},
						}))
					}
				case "client_append_user_msg":
					var p struct {
						ArchiveAfterTurn bool `json:"archiveAfterTurn"`
					}
					_ = json.Unmarshal(rpc.Params, &p)
					mu.Lock()
					appendCounts[tid]++
					appendArchiveMap[tid] = p.ArchiveAfterTurn
					mu.Unlock()
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "message_added",
						"params": map[string]any{
							"message": map[string]any{
								"role":      "assistant",
								"messageId": "M-msg-" + tid,
								"content":   []map[string]any{{"type": "text", "text": "ok reply"}},
								"state":     map[string]any{"type": "complete"},
							},
						},
					}))
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	pool := NewThreadPool()
	defer pool.Close()
	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:                   srv.URL,
		TokenProvider:             tp,
		ThreadPool:                pool,
		IncludeCostInfo:           true,
		PreventPaidCreditFallback: false,
	})
	require.NoError(t, err)
	exec := out.CustomizeExecutor(httpclient.NewHttpClient())

	// 1. Single-turn tool-less title generation -> archiveAfterTurn: true via RPC, no costInfo fetch, not pooled.
	titleReq, err := out.TransformRequest(context.Background(), &llm.Request{
		Model: "openai/gpt-6-luna",
		Messages: []llm.Message{
			{Role: "system", Content: llm.MessageContent{Content: lo.ToPtr("Generate a concise title for this conversation.")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("<chat>User: fix build</chat>")}},
		},
	})
	require.NoError(t, err)
	var titleHdr http.Header
	titleReq.OnResponseHeaders = func(_ context.Context, h http.Header) { titleHdr = h.Clone() }
	_, err = exec.Do(context.Background(), titleReq)
	require.NoError(t, err)
	titleTID := titleHdr.Get("X-Amp-Thread-Id")

	mu.Lock()
	require.True(t, appendArchiveMap[titleTID], "tool-less title request must set archiveAfterTurn: true")
	require.Empty(t, archivedThreads, "RPC-archived request does not need a redundant archiveThread call")
	mu.Unlock()
	require.Equal(t, int32(0), costInfoCalls.Load(), "ephemeral request must skip threadDisplayCostInfo when fallback protection is off")

	// 2. Establish a normal main thread in pool with full tools + PromptCacheKey.
	fullTools := []llm.Tool{
		{Type: "function", Function: llm.Function{Name: "bash", Parameters: json.RawMessage(`{"type":"object"}`)}},
		{Type: "function", Function: llm.Function{Name: "read", Parameters: json.RawMessage(`{"type":"object"}`)}},
	}
	mainReq1, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:          "openai/gpt-6-luna",
		PromptCacheKey: lo.ToPtr("omp-session-1"),
		Tools:          fullTools,
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("check 4K bitrate")}},
		},
	})
	require.NoError(t, err)
	var mainHdr1 http.Header
	mainReq1.OnResponseHeaders = func(_ context.Context, h http.Header) { mainHdr1 = h.Clone() }
	_, err = exec.Do(context.Background(), mainReq1)
	require.NoError(t, err)
	mainTID := mainHdr1.Get("X-Amp-Thread-Id")
	require.Equal(t, int32(1), costInfoCalls.Load(), "normal main thread still fetches cost info")

	// 3. /btw side-channel request with read-only tool + same PromptCacheKey + trailing tool_result + <btw>:
	// must NOT hijack main thread, must auto-start from /import without append_user_msg, and must archive itself.
	btwReq, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:          "openai/gpt-6-luna",
		PromptCacheKey: lo.ToPtr("omp-session-1"),
		Tools:          []llm.Tool{{Type: "function", Function: llm.Function{Name: "read", Parameters: json.RawMessage(`{"type":"object"}`)}}},
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("check 4K bitrate")}},
			{
				Role: "assistant",
				ToolCalls: []llm.ToolCall{{
					ID:       "call_x",
					Type:     "function",
					Function: llm.FunctionCall{Name: "read", Arguments: `{}`},
				}},
			},
			{Role: "tool", ToolCallID: lo.ToPtr("call_x"), Content: llm.MessageContent{Content: lo.ToPtr("done")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("<system-reminder>Ephemeral side-channel turn.</system-reminder>")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("<btw>Is IDA DB corrupted?</btw>")}},
		},
	})
	require.NoError(t, err)
	var btwHdr http.Header
	btwReq.OnResponseHeaders = func(_ context.Context, h http.Header) { btwHdr = h.Clone() }
	btwResp, err := exec.Do(context.Background(), btwReq)
	require.NoError(t, err)
	require.Contains(t, string(btwResp.Body), "IDA DB answer")
	btwTID := btwHdr.Get("X-Amp-Thread-Id")
	require.NotEqual(t, mainTID, btwTID, "/btw must never hijack main thread")

	mu.Lock()
	require.Equal(t, 0, appendCounts[btwTID], "/btw imported auto-start must not send duplicate append_user_msg")
	require.Contains(t, archivedThreads, btwTID, "/btw thread must be archived on completion")
	mu.Unlock()
	require.Equal(t, int32(1), costInfoCalls.Load(), "/btw must skip threadDisplayCostInfo when fallback protection is off")

	// 4. Subsequent real follow-up on main session still reuses the untouched main thread!
	mainReq2, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:          "openai/gpt-6-luna",
		PromptCacheKey: lo.ToPtr("omp-session-1"),
		Tools:          fullTools,
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("check 4K bitrate")}},
			{Role: "assistant", Content: llm.MessageContent{Content: lo.ToPtr("ok reply")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("now check audio sync")}},
		},
	})
	require.NoError(t, err)
	var mainHdr2 http.Header
	mainReq2.OnResponseHeaders = func(_ context.Context, h http.Header) { mainHdr2 = h.Clone() }
	_, err = exec.Do(context.Background(), mainReq2)
	require.NoError(t, err)
	require.Equal(t, "reused", mainHdr2.Get("X-Amp-Session-Mode"))
	require.Equal(t, mainTID, mainHdr2.Get("X-Amp-Thread-Id"))
}

func TestIsSystemEnvelopeOnlyAndHandoffEphemeral(t *testing.T) {
	require.True(t, isSystemEnvelopeOnly("<system-reminder> 9 todo items still open. </system-reminder>"))
	require.True(t, isSystemEnvelopeOnly("<system-notice> Background job sh-5 completed. </system-notice>"))
	require.True(t, isSystemEnvelopeOnly("<irc> Incoming IRC message from agent `17172`: ACK </irc>"))
	require.True(t, isSystemEnvelopeOnly("<system-reminder>A</system-reminder>\n\n<system-notice>B\nline2</system-notice>\n\n<irc>C</irc>"))

	require.False(t, isSystemEnvelopeOnly(""))
	require.False(t, isSystemEnvelopeOnly("   "))
	require.False(t, isSystemEnvelopeOnly("actually stop and check foo.go"))
	require.False(t, isSystemEnvelopeOnly("<system-reminder>state</system-reminder>\n\nactually stop"))
	require.False(t, isSystemEnvelopeOnly("<irc>Incoming</irc>\n\nhuman reply"))
	require.False(t, isSystemEnvelopeOnly("<system-reminder>Ephemeral</system-reminder>\n\n<btw>question</btw>"))
	require.False(t, isSystemEnvelopeOnly("<critical>Write a handoff document for another instance of yourself.</critical>"))
	require.False(t, isSystemEnvelopeOnly("<system-reminder>unclosed"))
	require.False(t, isSystemEnvelopeOnly("<irc>unclosed"))

	require.True(t, isEphemeralAuxRequest(&ampChatRequest{
		Messages: []ampMessage{
			{Role: "user", Text: "<critical> Write a handoff document for another instance of yourself. </critical>"},
		},
	}))
}

func TestToolResultWithSystemReminderReusesLiveThreadAndFoldsNotice(t *testing.T) {
	const threadID = "T-01a2ad00-0000-7000-8000-000000000040"
	var (
		createCalls     atomic.Int32
		appendCalls     atomic.Int32
		mu              sync.Mutex
		toolResultTexts []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			createCalls.Add(1)
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: threadID, WSToken: "ws_40"})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
				var rpc struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))
				switch rpc.Method {
				case "client_append_user_msg":
					n := appendCalls.Add(1)
					if n == 1 {
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-r1",
									"content": []map[string]any{
										{"type": "tool_use", "id": "TU-remind0000000000000001", "name": "bash", "input": map[string]any{"cmd": "ls"}},
									},
									"state": map[string]any{"type": "complete", "stopReason": "tool_use"},
								},
							},
						}))
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "tool_lease",
							"params": map[string]any{"toolCallId": "TU-remind0000000000000001", "toolName": "bash"},
						}))
					} else {
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-r3",
									"content":   []map[string]any{{"type": "text", "text": "Continued on same thread."}},
									"state":     map[string]any{"type": "complete"},
								},
							},
						}))
					}
				case "executor_tool_result":
					var p struct {
						Run struct {
							Result string `json:"result"`
						} `json:"run"`
					}
					_ = json.Unmarshal(rpc.Params, &p)
					mu.Lock()
					toolResultTexts = append(toolResultTexts, p.Run.Result)
					mu.Unlock()
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "message_added",
						"params": map[string]any{
							"message": map[string]any{
								"role":      "assistant",
								"messageId": "M-r2",
								"content":   []map[string]any{{"type": "text", "text": "Tool done and todo noted."}},
								"state":     map[string]any{"type": "complete"},
							},
						},
					}))
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	pool := NewThreadPool()
	defer pool.Close()
	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:       srv.URL,
		TokenProvider: tp,
		ThreadPool:    pool,
	})
	require.NoError(t, err)
	exec := out.CustomizeExecutor(httpclient.NewHttpClient())

	tools := []llm.Tool{{
		Type:     "function",
		Function: llm.Function{Name: "bash", Parameters: json.RawMessage(`{"type":"object"}`)},
	}}

	// Turn 1: creates thread and triggers bash tool call.
	req1, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:          "openai/gpt-6.3-astra",
		PromptCacheKey: lo.ToPtr("omp-remind-sess"),
		Tools:          tools,
		Messages:       []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("list files")}}},
	})
	require.NoError(t, err)
	var hdr1 http.Header
	req1.OnResponseHeaders = func(_ context.Context, h http.Header) { hdr1 = h.Clone() }
	_, err = exec.Do(context.Background(), req1)
	require.NoError(t, err)
	require.Equal(t, "new", hdr1.Get("X-Amp-Session-Mode"))

	// Turn 2: returns tool result PLUS trailing omp <system-reminder> and <system-notice> -> MUST reuse live thread!
	req2, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:          "openai/gpt-6.3-astra",
		PromptCacheKey: lo.ToPtr("omp-remind-sess"),
		Tools:          tools,
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("list files")}},
			{
				Role: "assistant",
				ToolCalls: []llm.ToolCall{{
					ID:       "TU-remind0000000000000001",
					Type:     "function",
					Function: llm.FunctionCall{Name: "bash", Arguments: `{"cmd":"ls"}`},
				}},
			},
			{Role: "tool", ToolCallID: lo.ToPtr("TU-remind0000000000000001"), Content: llm.MessageContent{Content: lo.ToPtr("main.go")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("<system-reminder> 9 todo items still open. </system-reminder>")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("<system-notice> Background job sh-5 completed. </system-notice>")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("<irc> Incoming IRC message from agent 17172: synced. </irc>")}},
		},
	})
	require.NoError(t, err)
	var hdr2 http.Header
	req2.OnResponseHeaders = func(_ context.Context, h http.Header) { hdr2 = h.Clone() }
	resp2, err := exec.Do(context.Background(), req2)
	require.NoError(t, err)
	require.Contains(t, string(resp2.Body), "Tool done and todo noted.")
	require.Equal(t, "reused", hdr2.Get("X-Amp-Session-Mode"))
	require.Equal(t, threadID, hdr2.Get("X-Amp-Thread-Id"))
	require.Equal(t, int32(1), createCalls.Load(), "trailing <system-reminder>/<system-notice>/<irc> after tool_result must NOT split thread")
	require.Equal(t, int32(1), appendCalls.Load(), "must fold notice into SendToolResult without queuing an extra append_user_msg")

	mu.Lock()
	require.Len(t, toolResultTexts, 1)
	require.Equal(t, "main.go\n\n<system-reminder> 9 todo items still open. </system-reminder>\n\n<system-notice> Background job sh-5 completed. </system-notice>\n\n<irc> Incoming IRC message from agent 17172: synced. </irc>", toolResultTexts[0])
	mu.Unlock()

	// Turn 3: omp strips ephemeral reminder/notice from Turn 2 history when sending next user follow-up ->
	// Tier 4 MUST still reuse the same thread via matching preceding assistant hash!
	req3, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:          "openai/gpt-6.3-astra",
		PromptCacheKey: lo.ToPtr("omp-remind-sess"),
		Tools:          tools,
		Messages: []llm.Message{
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("list files")}},
			{
				Role: "assistant",
				ToolCalls: []llm.ToolCall{{
					ID:       "TU-remind0000000000000001",
					Type:     "function",
					Function: llm.FunctionCall{Name: "bash", Arguments: `{"cmd":"ls"}`},
				}},
			},
			{Role: "tool", ToolCallID: lo.ToPtr("TU-remind0000000000000001"), Content: llm.MessageContent{Content: lo.ToPtr("main.go")}},
			{Role: "assistant", Content: llm.MessageContent{Content: lo.ToPtr("Tool done and todo noted.")}},
			{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("now run tests")}},
		},
	})
	require.NoError(t, err)
	var hdr3 http.Header
	req3.OnResponseHeaders = func(_ context.Context, h http.Header) { hdr3 = h.Clone() }
	resp3, err := exec.Do(context.Background(), req3)
	require.NoError(t, err)
	require.Contains(t, string(resp3.Body), "Continued on same thread.")
	require.Equal(t, "reused", hdr3.Get("X-Amp-Session-Mode"))
	require.Equal(t, threadID, hdr3.Get("X-Amp-Thread-Id"))
	require.Equal(t, int32(1), createCalls.Load(), "all 3 turns must stay in 1 single Amp thread")
}

func TestThreadPool_EvictPendingToolThreadCancelsBeforeClose(t *testing.T) {
	var (
		threadSeq   atomic.Int32
		cancelCalls atomic.Int32
		mu          sync.Mutex
		cancelledID []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			n := threadSeq.Add(1)
			tid := "T-01a2ad00-0000-7000-8000-00000000005" + string(rune('0'+n))
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: tid, WSToken: "ws_50"})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			tid := r.URL.Query().Get("rvt-key")
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
				var rpc struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				if rpc.Method == "client_cancel" {
					cancelCalls.Add(1)
					mu.Lock()
					cancelledID = append(cancelledID, tid)
					mu.Unlock()
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))
				if rpc.Method == "client_append_user_msg" {
					if strings.HasSuffix(tid, "1") {
						// Thread 1 pauses on a pending tool lease.
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-c1",
									"content": []map[string]any{
										{"type": "tool_use", "id": "TU-cancel0000000000000001", "name": "wait", "input": map[string]any{"seconds": 60}},
									},
									"state": map[string]any{"type": "complete", "stopReason": "tool_use"},
								},
							},
						}))
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "tool_lease",
							"params": map[string]any{"toolCallId": "TU-cancel0000000000000001", "toolName": "wait"},
						}))
					} else {
						// Thread 2 finishes cleanly with no pending tools.
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-c2",
									"content":   []map[string]any{{"type": "text", "text": "idle reply"}},
									"state":     map[string]any{"type": "complete"},
								},
							},
						}))
					}
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	pool := NewThreadPool()
	defer pool.Close()
	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:       srv.URL,
		TokenProvider: tp,
		ThreadPool:    pool,
	})
	require.NoError(t, err)
	exec := out.CustomizeExecutor(httpclient.NewHttpClient())

	// Thread 1: ends with a pending tool lease.
	req1, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:    "openai/gpt-6.3-astra",
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("wait a bit")}}},
		Tools:    []llm.Tool{{Type: "function", Function: llm.Function{Name: "wait", Parameters: json.RawMessage(`{"type":"object"}`)}}},
	})
	require.NoError(t, err)
	var hdr1 http.Header
	req1.OnResponseHeaders = func(_ context.Context, h http.Header) { hdr1 = h.Clone() }
	_, err = exec.Do(context.Background(), req1)
	require.NoError(t, err)
	pendingTID := hdr1.Get("X-Amp-Thread-Id")

	// Thread 2: ends idle with no pending tool calls.
	req2, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:    "openai/gpt-6.3-astra",
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("just say hi")}}},
	})
	require.NoError(t, err)
	_, err = exec.Do(context.Background(), req2)
	require.NoError(t, err)

	// Trigger idle TTL eviction across both threads.
	pool.evictExpired(time.Now().Add(defaultPoolIdleTTL + time.Minute))

	require.Equal(t, int32(1), cancelCalls.Load(), "only the thread with pending tool leases should send client_cancel on eviction")
	mu.Lock()
	require.Equal(t, []string{pendingTID}, cancelledID)
	mu.Unlock()
}

func TestAmpOutbound_SubscriptionLimitErrorMapsTo429TriggersPauseAndDeletesNewThread(t *testing.T) {
	const threadID = "T-01a2ad00-0000-7000-8000-000000000060"
	retryUntil := time.Now().Add(45 * time.Minute).UTC().Truncate(time.Second)

	var (
		createCalls atomic.Int32
		deleteCalls atomic.Int32
		mu          sync.Mutex
		deletedTIDs []string
		pausedUntil time.Time
		pauseReason string
		pausedFam   string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			createCalls.Add(1)
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: threadID, WSToken: "ws_60"})
		case r.URL.Path == "/api/internal" && r.URL.RawQuery == "deleteThread":
			var body struct {
				Params struct {
					Thread string `json:"thread"`
				} `json:"params"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			deleteCalls.Add(1)
			mu.Lock()
			deletedTIDs = append(deletedTIDs, body.Params.Thread)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{}})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
				var rpc struct {
					ID     string `json:"id"`
					Method string `json:"method"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))
				if rpc.Method == "client_append_user_msg" {
					// Emit real Amp wire error_set with object modelProvider ($se) & upstreamProvider (GOt).
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "error_set",
						"params": map[string]any{
							"seq": 3,
							"error": map[string]any{
								"code":    "MODEL_PROVIDER_ERROR",
								"message": "subscription_sharing_usage_limit_exceeded: The ChatGPT user has reached their Subscription Sharing usage limit. Ask the user to try again after their usage limit resets or use an API key.",
								"modelProvider": map[string]any{
									"kind":           "model-provider",
									"connectionID":   "conn_chatgpt_1",
									"connectionType": "chatgpt",
									"modelID":        "openai/gpt-6.3-astra",
									"reasonCode":     "quota-exhausted",
									"retryAfter":     retryUntil.UnixMilli(),
								},
								"upstreamProvider": map[string]any{
									"kind":        "upstream-model-provider",
									"provider":    "openai",
									"displayName": "OpenAI",
								},
							},
						},
					}))
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)

	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:       srv.URL,
		TokenProvider: tp,
		IsModelPaused: func(model string) (bool, string) {
			mu.Lock()
			defer mu.Unlock()
			if pausedFam != "" && ModelProviderFamily(model) == pausedFam && time.Now().Before(pausedUntil) {
				return true, pauseReason
			}
			return false, ""
		},
		OnSubscriptionError: func(_ context.Context, ev SubscriptionErrorEvent) {
			mu.Lock()
			pausedFam = ev.ProviderFamily
			pauseReason = ev.PauseReason
			pausedUntil = ev.RetryAfter
			mu.Unlock()
		},
	})
	require.NoError(t, err)
	exec := out.CustomizeExecutor(httpclient.NewHttpClient())

	req1, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:    "openai/gpt-6.3-astra",
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}}},
	})
	require.NoError(t, err)

	_, err = exec.Do(context.Background(), req1)
	require.Error(t, err)

	var respErr *llm.ResponseError
	require.ErrorAs(t, err, &respErr)
	require.Equal(t, http.StatusTooManyRequests, respErr.StatusCode, "subscription limit error must map to 429, not retryable 502")
	require.Equal(t, "rate_limit_error", respErr.Detail.Type)
	require.Equal(t, "subscription_sharing_usage_limit_exceeded", respErr.Detail.Code)
	require.Contains(t, respErr.Detail.Message, "subscription_sharing_usage_limit_exceeded")

	// Failed brand-new thread must be cleaned up immediately so no orphaned Error thread remains.
	require.Equal(t, int32(1), deleteCalls.Load())
	mu.Lock()
	require.Equal(t, []string{threadID}, deletedTIDs)
	require.Equal(t, "openai", pausedFam)
	require.Equal(t, PauseReasonSubscriptionQuota, pauseReason)
	require.WithinDuration(t, retryUntil, pausedUntil, time.Second)
	mu.Unlock()

	// Subsequent request on openai/* must be rejected locally BEFORE creating another thread on Amp.
	req2, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:    "openai/gpt-6-luna",
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("retry")}}},
	})
	require.NoError(t, err)
	_, err = exec.Do(context.Background(), req2)
	require.Error(t, err)
	var respErr2 *llm.ResponseError
	require.ErrorAs(t, err, &respErr2)
	require.Equal(t, http.StatusTooManyRequests, respErr2.StatusCode)
	require.Equal(t, PauseReasonSubscriptionQuota, respErr2.Detail.Code)
	require.Equal(t, int32(1), createCalls.Load(), "paused provider family must not create any new Amp thread")
}

func TestClassifyAmpErrorSet_ObjectSchemasAndTitleSourceIgnored(t *testing.T) {
	now := time.Now()

	t.Run("subscription-no-usage details pauses whole channel as 429", func(t *testing.T) {
		raw := []byte(`{"type":"error_set","seq":2,"error":{"code":"USAGE_ERROR","message":"Workspace usage limit reached","details":{"kind":"subscription-no-usage","plan":"megawatt","workspaceCapped":true}}}`)
		var es ErrorSetEvent
		require.NoError(t, json.Unmarshal(raw, &es))
		ae := classifyErrorSet(&es, now)
		require.Equal(t, http.StatusTooManyRequests, ae.StatusCode)
		require.Equal(t, PauseReasonSubscriptionQuota, ae.PauseReason)
		require.Empty(t, ae.ProviderFamily)
		require.True(t, ae.NonRetryable)
	})

	t.Run("generic fatal MODEL_PROVIDER_ERROR marks non-retryable without unmarshal failure", func(t *testing.T) {
		raw := []byte(`{"type":"error_set","seq":2,"error":{"code":"MODEL_PROVIDER_ERROR","message":"Upstream returned 502 Bad Gateway","modelProvider":{"kind":"model-provider","connectionID":"c1","connectionType":"claude"},"upstreamProvider":{"kind":"upstream-model-provider","provider":"anthropic","displayName":"Anthropic"}}}`)
		var es ErrorSetEvent
		require.NoError(t, json.Unmarshal(raw, &es))
		ae := classifyErrorSet(&es, now)
		require.Equal(t, "MODEL_PROVIDER_ERROR", ae.Code)
		require.Equal(t, "anthropic", ae.ProviderFamily)
		require.True(t, ae.NonRetryable)
		require.True(t, IsNonRetryableCode(ae.Code))
	})

	t.Run("title-generation source error_set does not fail main WaitTurn", func(t *testing.T) {
		const threadID = "T-01a2ad00-0000-7000-8000-000000000061"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/api/thread-actors":
				_ = json.NewEncoder(w).Encode(ThreadActorCredentials{ThreadID: threadID, WSToken: "ws_61"})
			case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
					var rpc struct {
						ID     string `json:"id"`
						Method string `json:"method"`
					}
					if json.Unmarshal(data, &rpc) != nil {
						continue
					}
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
					}))
					if rpc.Method == "client_append_user_msg" {
						// Background title-generation error arrives first and must be ignored.
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "error_set",
							"params": map[string]any{
								"seq": 1,
								"error": map[string]any{
									"code":    "MODEL_PROVIDER_ERROR",
									"source":  "title-generation",
									"message": "title generation failed",
								},
							},
						}))
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-61",
									"content":   []map[string]any{{"type": "text", "text": "main turn succeeded"}},
									"state":     map[string]any{"type": "complete"},
								},
							},
						}))
					}
				}
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tp, err := NewTokenProvider(TokenProviderParams{
			BaseURL:     srv.URL,
			Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
			StaticKey:   true,
		})
		require.NoError(t, err)
		out, err := NewOutboundTransformerWithConfig(&Config{BaseURL: srv.URL, TokenProvider: tp})
		require.NoError(t, err)
		req, err := out.TransformRequest(context.Background(), &llm.Request{
			Model:    "openai/gpt-6-luna",
			Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}}},
		})
		require.NoError(t, err)
		resp, err := out.CustomizeExecutor(httpclient.NewHttpClient()).Do(context.Background(), req)
		require.NoError(t, err)
		require.Contains(t, string(resp.Body), "main turn succeeded")
	})
}

func TestIsReconnectableSessionError_MatchesAmpCLIRules(t *testing.T) {
	reconnectable := []struct {
		name string
		err  error
	}{
		{"rivet actor.stopped", websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: "actor.stopped"}},
		{"rivet actor.stopped with rayId", websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: "actor.stopped#ray_99"}},
		{"rivet actor.stopping", websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: "actor.stopping"}},
		{"rivet actor.restarting", websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: "actor.restarting"}},
		{"rivet ws.going_away", websocket.CloseError{Code: websocket.StatusGoingAway, Reason: "ws.going_away"}},
		{"rivet guard wake retries", websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: "guard.actor_wake_retries_exceeded"}},
		{"envoy shutting down", websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: "envoy shutting down"}},
		{"ws StatusGoingAway", websocket.CloseError{Code: websocket.StatusGoingAway, Reason: ""}},
		{"ws StatusServiceRestart", websocket.CloseError{Code: websocket.StatusServiceRestart, Reason: ""}},
		{"wrapped SessionClosedError with ActorStopping", &SessionClosedError{Err: io.EOF, ActorStopping: true}},
		{"RPC ACTOR_STOPPING by code", &RPCError{Method: "client_append_user_msg", Code: -32000, Message: "stopping", Data: json.RawMessage(`{"code":"ACTOR_STOPPING"}`)}},
		{"RPC ACTOR_STOPPING by message", &RPCError{Method: "client_append_user_msg", Code: -32000, Message: actorStoppingRPCMessage}},
		{"RPC AUTHORIZATION_EXPIRED", &RPCError{Method: "client_append_user_msg", Code: -32000, Message: "expired", Data: json.RawMessage(`{"code":"AUTHORIZATION_EXPIRED"}`)}},
		{"RPC internal -32603", &RPCError{Method: "client_append_user_msg", Code: -32603, Message: "internal"}},
	}
	for _, tc := range reconnectable {
		t.Run("reconnectable/"+tc.name, func(t *testing.T) {
			require.True(t, IsReconnectableSessionError(tc.err))
		})
	}

	nonReconnectable := []struct {
		name string
		err  error
	}{
		{"nil", nil},
		{"context canceled", context.Canceled},
		{"context deadline", context.DeadlineExceeded},
		{"lease revoked", errLeaseRevoked},
		{"actor model provider error", &ActorError{Code: "MODEL_PROVIDER_ERROR", Message: "quota"}},
		{"auth failed 1000", websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: "Authentication failed"}},
		{"rivet auth code 4401", websocket.CloseError{Code: 4401, Reason: "actor.stopped"}},
		{"rivet conflict code 4409", websocket.CloseError{Code: 4409, Reason: "replaced"}},
		{"policy violation 1008", websocket.CloseError{Code: websocket.StatusPolicyViolation, Reason: "forbidden"}},
		{"db accessed after actor stopped", websocket.CloseError{Code: websocket.StatusNormalClosure, Reason: "database accessed after actor stopped"}},
		{"bare EOF without stopping", io.EOF},
		{"invalid params RPC -32602", &RPCError{Method: "client_append_user_msg", Code: -32602, Message: "Invalid method params"}},
	}
	for _, tc := range nonReconnectable {
		t.Run("non_reconnectable/"+tc.name, func(t *testing.T) {
			require.False(t, IsReconnectableSessionError(tc.err))
		})
	}
}

func TestAmpOutbound_MidTurnActorStoppedReconnectsResumesAndDedups(t *testing.T) {
	origBase := wsReconnectBaseDelayNs.Swap(int64(5 * time.Millisecond))
	origMax := wsReconnectMaxDelayNs.Swap(int64(15 * time.Millisecond))
	origAttempts := wsReconnectMaxAttempts.Swap(4)
	defer func() {
		wsReconnectBaseDelayNs.Store(origBase)
		wsReconnectMaxDelayNs.Store(origMax)
		wsReconnectMaxAttempts.Store(origAttempts)
	}()

	const threadID = "T-01a2ad00-0000-7000-8000-000000000071"
	var (
		createCalls    atomic.Int32
		attachCalls    atomic.Int32
		deleteCalls    atomic.Int32
		wsConns        atomic.Int32
		mu             sync.Mutex
		resumeVersions []int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if tid, _ := body["threadId"].(string); tid != "" {
				require.Equal(t, threadID, tid)
				attachCalls.Add(1)
				// Server is already at version 6; mid-turn reconnect MUST still pass client's lastSeq (3), not 6.
				_ = json.NewEncoder(w).Encode(ThreadActorCredentials{
					ThreadID:      threadID,
					WSToken:       "ws_reconnect_tok",
					ThreadVersion: 6,
				})
				return
			}
			createCalls.Add(1)
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{
				ThreadID:      threadID,
				WSToken:       "ws_initial_tok",
				ThreadVersion: 0,
			})
		case r.URL.Path == "/api/internal" && r.URL.RawQuery == "deleteThread":
			deleteCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{}})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
			if err != nil {
				return
			}
			defer conn.CloseNow()
			connNum := wsConns.Add(1)
			ctx := r.Context()
			for {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				var rpc struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				if rpc.Method == "client_resume" {
					var p struct {
						Version int `json:"version"`
					}
					_ = json.Unmarshal(rpc.Params, &p)
					mu.Lock()
					resumeVersions = append(resumeVersions, p.Version)
					mu.Unlock()
				}
				result := map[string]any{"ok": true}
				if rpc.Method == "client_resume" && connNum == 1 {
					result["replayThroughSeq"] = 2
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": result,
				}))

				switch rpc.Method {
				case "client_append_user_msg":
					// Emit user message seq=3 + partial assistant delta, then abruptly stop actor mid-turn.
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "message_added",
						"params": map[string]any{
							"seq": 3,
							"message": map[string]any{
								"role":      "user",
								"messageId": "M-user-71",
								"content":   []map[string]any{{"type": "text", "text": "hello"}},
							},
						},
					}))
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "delta",
						"params": map[string]any{
							"messageId":  "M-asst-71",
							"role":       "assistant",
							"blockIndex": 0,
							"blocks": []map[string]any{{
								"type": "text",
								"text": "Hello ",
							}},
							"state": "generating",
						},
					}))
					_ = conn.Close(websocket.StatusNormalClosure, "actor.stopped")
					return
				case "client_resume":
					if connNum == 2 {
						// Reconnected actor replays the completed assistant message persisted before shutdown.
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"seq": 6,
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-asst-71",
									"content":   []map[string]any{{"type": "text", "text": "Hello world!"}},
									"state":     map[string]any{"type": "complete", "stopReason": "end_turn"},
								},
							},
						}))
					}
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	pool := NewThreadPool()
	defer pool.Close()
	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:       srv.URL,
		TokenProvider: tp,
		ThreadPool:    pool,
	})
	require.NoError(t, err)

	req, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:    "openai/gpt-6-luna",
		Stream:   lo.ToPtr(true),
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hello")}}},
	})
	require.NoError(t, err)

	rawStream, err := out.CustomizeExecutor(httpclient.NewHttpClient()).DoStream(context.Background(), req)
	require.NoError(t, err)
	llmStream, err := out.TransformStream(context.Background(), req, rawStream)
	require.NoError(t, err)
	defer func() { _ = llmStream.Close() }()

	var chunks []string
	for llmStream.Next() {
		c := llmStream.Current()
		if len(c.Choices) > 0 && c.Choices[0].Delta != nil && c.Choices[0].Delta.Content.Content != nil {
			chunks = append(chunks, *c.Choices[0].Delta.Content.Content)
		}
	}
	require.NoError(t, llmStream.Err())
	require.Equal(t, []string{"Hello ", "world!"}, chunks, "reconnected replay must emit only unsent suffix with no duplication")
	require.Equal(t, int32(1), createCalls.Load())
	require.Equal(t, int32(1), attachCalls.Load())
	require.Equal(t, int32(0), deleteCalls.Load(), "recovered thread must not be deleted")

	mu.Lock()
	require.Equal(t, []int{0, 3}, resumeVersions, "mid-turn reconnect must resume from last observed seq, not higher server ThreadVersion")
	mu.Unlock()
}

func TestAmpOutbound_ActorStoppingWith503RedeployRecoversToolTurnAndIdempotentDispatch(t *testing.T) {
	origBase := wsReconnectBaseDelayNs.Swap(int64(5 * time.Millisecond))
	origMax := wsReconnectMaxDelayNs.Swap(int64(15 * time.Millisecond))
	origAttempts := wsReconnectMaxAttempts.Swap(5)
	defer func() {
		wsReconnectBaseDelayNs.Store(origBase)
		wsReconnectMaxDelayNs.Store(origMax)
		wsReconnectMaxAttempts.Store(origAttempts)
	}()

	const threadID = "T-01a2ad00-0000-7000-8000-000000000072"
	var (
		attachCalls atomic.Int32
		wsConns     atomic.Int32
		acks        atomic.Int32
		mu          sync.Mutex
		sentMsgIDs  []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if tid, _ := body["threadId"].(string); tid != "" {
				n := attachCalls.Add(1)
				if n == 2 {
					// Simulate Rivet redeploy returning transient 503 during mid-turn reconnect.
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = w.Write([]byte(`{"error":"Actor stopping: Cannot accept new connections while actor is stopping"}`))
					return
				}
				_ = json.NewEncoder(w).Encode(ThreadActorCredentials{
					ThreadID:      threadID,
					WSToken:       "ws_reconnected",
					ThreadVersion: 10,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{
				ThreadID:      threadID,
				WSToken:       "ws_init",
				ThreadVersion: 0,
			})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
			if err != nil {
				return
			}
			defer conn.CloseNow()
			connNum := wsConns.Add(1)
			ctx := r.Context()
			for {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				var rpc struct {
					ID     string          `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}

				if rpc.Method == "client_append_user_msg" {
					var p struct {
						MessageID string `json:"messageId"`
					}
					_ = json.Unmarshal(rpc.Params, &p)
					mu.Lock()
					sentMsgIDs = append(sentMsgIDs, p.MessageID)
					mu.Unlock()
					if connNum == 1 {
						// Conn #1 rejects append with ACTOR_STOPPING RPC error -> client must reconnect & replay same messageId.
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0",
							"id":      rpc.ID,
							"error": map[string]any{
								"code":    -32000,
								"message": actorStoppingRPCMessage,
								"data":    map[string]any{"code": "ACTOR_STOPPING"},
							},
						}))
						_ = conn.Close(websocket.StatusNormalClosure, "actor.stopped")
						return
					}
				}

				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))

				switch rpc.Method {
				case "executor_tool_lease_ack":
					acks.Add(1)
				case "client_append_user_msg":
					// Conn #2 starts streaming partial tool_use, then receives ACTOR_STOPPING notice + actor.stopped#ray42.
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "delta",
						"params": map[string]any{
							"messageId":  "M-tool-old",
							"role":       "assistant",
							"blockIndex": 0,
							"blocks": []map[string]any{{
								"type":                  "tool_use",
								"id":                    "TU-redeploy",
								"name":                  "read",
								"inputPartialJSONDelta": map[string]any{"json": `{"path":"a.`},
							}},
							"state": "generating",
						},
					}))
					_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
						"jsonrpc": "2.0", "method": "error",
						"params": map[string]any{
							"code":    "ACTOR_STOPPING",
							"message": "Actor is stopping",
						},
					}))
					_ = conn.Close(websocket.StatusNormalClosure, "actor.stopped#ray42")
					return
				case "client_resume":
					if connNum == 3 {
						// Conn #3 (after transient 503 backoff) completes the tool turn cleanly with a fresh messageId.
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "message_added",
							"params": map[string]any{
								"seq": 5,
								"message": map[string]any{
									"role":      "assistant",
									"messageId": "M-tool-restarted",
									"content": []map[string]any{{
										"type":  "tool_use",
										"id":    "TU-redeploy",
										"name":  "read",
										"input": map[string]any{"path": "a.go"},
									}},
									"state": map[string]any{"type": "complete", "stopReason": "tool_use"},
								},
							},
						}))
						_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
							"jsonrpc": "2.0", "method": "tool_lease",
							"params": map[string]any{
								"toolCallId": "TU-redeploy",
								"toolName":   "read",
								"args":       map[string]any{"path": "a.go"},
							},
						}))
					}
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	pool := NewThreadPool()
	defer pool.Close()
	out, err := NewOutboundTransformerWithConfig(&Config{
		BaseURL:       srv.URL,
		TokenProvider: tp,
		ThreadPool:    pool,
	})
	require.NoError(t, err)

	req, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:    "openai/gpt-6-luna",
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("read a.go")}}},
		Tools:    []llm.Tool{{Type: "function", Function: llm.Function{Name: "read", Parameters: json.RawMessage(`{"type":"object"}`)}}},
	})
	require.NoError(t, err)

	resp, err := out.CustomizeExecutor(httpclient.NewHttpClient()).Do(context.Background(), req)
	require.NoError(t, err)
	parsed, err := out.TransformResponse(context.Background(), resp)
	require.NoError(t, err)
	require.Len(t, parsed.Choices[0].Message.ToolCalls, 1)
	require.Equal(t, "TU-redeploy", parsed.Choices[0].Message.ToolCalls[0].ID)
	require.Equal(t, `{"path":"a.go"}`, parsed.Choices[0].Message.ToolCalls[0].Function.Arguments)
	require.Equal(t, int32(1), acks.Load())
	require.Equal(t, int32(3), attachCalls.Load(), "1 dispatch reattach + 1 failed 503 attach + 1 recovered attach")
	require.Equal(t, int32(3), wsConns.Load())

	mu.Lock()
	require.Len(t, sentMsgIDs, 2)
	require.Equal(t, sentMsgIDs[0], sentMsgIDs[1], "replayed client_append_user_msg must reuse identical messageId")
	mu.Unlock()
}

func TestAmpOutbound_MidTurnActorStoppedExhaustionReturnsErrorWithoutPanic(t *testing.T) {
	origBase := wsReconnectBaseDelayNs.Swap(int64(5 * time.Millisecond))
	origMax := wsReconnectMaxDelayNs.Swap(int64(10 * time.Millisecond))
	origAttempts := wsReconnectMaxAttempts.Swap(2)
	defer func() {
		wsReconnectBaseDelayNs.Store(origBase)
		wsReconnectMaxDelayNs.Store(origMax)
		wsReconnectMaxAttempts.Store(origAttempts)
	}()

	const threadID = "T-01a2ad00-0000-7000-8000-000000000073"
	var attachCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/thread-actors":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if tid, _ := body["threadId"].(string); tid != "" {
				attachCalls.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"Actor is stopping"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(ThreadActorCredentials{
				ThreadID:      threadID,
				WSToken:       "ws_init",
				ThreadVersion: 0,
			})
		case r.URL.Path == "/api/internal" && r.URL.RawQuery == "deleteThread":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{}})
		case strings.HasPrefix(r.URL.Path, "/actors/gateway/threadActor/websocket"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"rivet"}})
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
				var rpc struct {
					ID     string `json:"id"`
					Method string `json:"method"`
				}
				if json.Unmarshal(data, &rpc) != nil {
					continue
				}
				_ = conn.Write(ctx, websocket.MessageText, mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": rpc.ID, "result": map[string]any{"ok": true},
				}))
				if rpc.Method == "client_append_user_msg" {
					_ = conn.Close(websocket.StatusNormalClosure, "actor.stopped")
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tp, err := NewTokenProvider(TokenProviderParams{
		BaseURL:     srv.URL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test"},
		StaticKey:   true,
	})
	require.NoError(t, err)
	out, err := NewOutboundTransformerWithConfig(&Config{BaseURL: srv.URL, TokenProvider: tp})
	require.NoError(t, err)
	req, err := out.TransformRequest(context.Background(), &llm.Request{
		Model:    "openai/gpt-6-luna",
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}}},
	})
	require.NoError(t, err)

	_, err = out.CustomizeExecutor(httpclient.NewHttpClient()).Do(context.Background(), req)
	require.Error(t, err)
	var respErr *llm.ResponseError
	require.True(t, errors.As(err, &respErr))
	require.Contains(t, respErr.Detail.Message, "actor.stopped")
	require.Contains(t, respErr.Detail.Message, "reconnect failed")
	require.Equal(t, int32(2), attachCalls.Load())
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
