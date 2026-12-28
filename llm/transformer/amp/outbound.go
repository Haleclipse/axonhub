// 职责: 实现 Amp 渠道的 OutboundTransformer 与自定义执行器（threadActor 会话创建/池化复用/历史导入、流式执行、合成诊断头与费用/上下文回填）。
// 关联文件:
//   llm/transformer/amp/auth.go
//   llm/transformer/amp/client.go
//   llm/transformer/amp/session.go
//   llm/transformer/amp/pool.go
//   llm/transformer/amp/request.go
//   llm/transformer/amp/stream.go
//   llm/transformer/amp/aggregate.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   TransformRequest 将可读的 JSON ampChatRequest 写入 Body 与 JSONBody 以确保执行记录可读；
//   真正发往上游由 ampExecutor 走 RivetKit threadActor WebSocket。
//   合成 X-Amp-* 响应头通过 req.OnResponseHeaders 写入，线程建立时即先写一次，确保失败记录也能拿到 Thread URL。
//   threadDisplayCostInfo 与 context-analysis 仅在首轮/本轮推理结束后短超时拉取，绝不阻塞下游流式增量。
//   POST /import 末尾为 role:user（含 [tool_result..., user?]）时 Amp 会在 bootstrap 后自动启动推理，
//   此时禁止调用 DrainStaleEvents 或补发合成 client_append_user_msg，以免产生排队幽灵轮次与错位回复。

package amp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/samber/lo"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/pipeline"
	"github.com/looplj/axonhub/llm/streams"
	"github.com/looplj/axonhub/llm/transformer"
	"github.com/looplj/axonhub/llm/transformer/shared"
)

const (
	enrichmentTimeout                = 3 * time.Second
	costInfoToolTurnMinInterval      = 2 * time.Minute
	costInfoFallbackToolTurnInterval = 90 * time.Second
	costInfoFinalTurnMinInterval     = 30 * time.Second
	costInfoRateLimitCooldown        = 5 * time.Minute
)

// PaidCreditFallbackEvent describes a turn that consumed paid Amp credits while protection was enabled.
type PaidCreditFallbackEvent struct {
	ThreadID     string
	Model        string
	BillingRoute string
	TotalCostUSD float64
}

// Config configures an Amp OutboundTransformer.
type Config struct {
	BaseURL                   string
	ClientVersion             string
	Hostname                  string
	WorkspaceBase             string
	TokenProvider             *TokenProvider
	HTTPClient                *httpclient.HttpClient
	ThreadPool                *ThreadPool
	PreventPaidCreditFallback bool
	IncludeCostInfo           bool
	IncludeContextAnalysis    bool
	IsPaused                  func() bool
	IsModelPaused             func(model string) (bool, string)
	OnPaidCreditFallback      func(ctx context.Context, ev PaidCreditFallbackEvent)
	OnSubscriptionError       func(ctx context.Context, ev SubscriptionErrorEvent)
}

// OutboundTransformer implements transformer.Outbound and pipeline.ChannelCustomizedExecutor for Amp.
type OutboundTransformer struct {
	baseURL                   string
	clientVersion             string
	hostname                  string
	workspaceBase             string
	tokens                    *TokenProvider
	client                    *Client
	pool                      *ThreadPool
	preventPaidCreditFallback bool
	includeCostInfo           bool
	includeContextAnalysis    bool
	isPaused                  func() bool
	isModelPaused             func(model string) (bool, string)
	onPaidCreditFallback      func(ctx context.Context, ev PaidCreditFallbackEvent)
	onSubscriptionError       func(ctx context.Context, ev SubscriptionErrorEvent)
}

var (
	_ transformer.Outbound               = (*OutboundTransformer)(nil)
	_ pipeline.ChannelCustomizedExecutor = (*OutboundTransformer)(nil)
)

// NewOutboundTransformerWithConfig creates an Amp outbound transformer.
func NewOutboundTransformerWithConfig(cfg *Config) (*OutboundTransformer, error) {
	if cfg == nil {
		return nil, errors.New("config is required for Amp transformer")
	}
	if cfg.TokenProvider == nil {
		return nil, errors.New("TokenProvider is required for Amp transformer")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	clientVersion := strings.TrimSpace(cfg.ClientVersion)
	if clientVersion == "" {
		clientVersion = DefaultCLIVersion
	}
	hostname := strings.TrimSpace(cfg.Hostname)
	if hostname == "" {
		hostname = DefaultHostname
	}
	workspaceBase := strings.TrimSpace(cfg.WorkspaceBase)
	if workspaceBase == "" {
		workspaceBase = DefaultWorkspaceBase
	}
	pool := cfg.ThreadPool
	if pool == nil {
		pool = NewThreadPool()
	}

	return &OutboundTransformer{
		baseURL:                   baseURL,
		clientVersion:             clientVersion,
		hostname:                  hostname,
		workspaceBase:             workspaceBase,
		tokens:                    cfg.TokenProvider,
		client:                    NewClient(cfg.TokenProvider, cfg.HTTPClient),
		pool:                      pool,
		preventPaidCreditFallback: cfg.PreventPaidCreditFallback,
		includeCostInfo:           cfg.IncludeCostInfo,
		includeContextAnalysis:    cfg.IncludeContextAnalysis,
		isPaused:                  cfg.IsPaused,
		isModelPaused:             cfg.IsModelPaused,
		onPaidCreditFallback:      cfg.OnPaidCreditFallback,
		onSubscriptionError:       cfg.OnSubscriptionError,
	}, nil
}

// Client returns the underlying Amp HTTP client (useful for model fetching/testing).
func (t *OutboundTransformer) Client() *Client { return t.client }

// TokenProvider returns the configured Amp TokenProvider.
func (t *OutboundTransformer) TokenProvider() *TokenProvider { return t.tokens }

func (t *OutboundTransformer) APIFormat() llm.APIFormat {
	return llm.APIFormatAmpThread
}

// AllowPassThroughBody disables passthrough because Amp uses RivetKit WebSocket JSON-RPC.
func (t *OutboundTransformer) AllowPassThroughBody(_ context.Context, _ *llm.Request, _ *httpclient.Request) bool {
	return false
}

func (t *OutboundTransformer) TransformRequest(ctx context.Context, llmReq *llm.Request) (*httpclient.Request, error) {
	hostname, wsPath, projectDisplay := ResolveBootstrapEnv(t.hostname, t.workspaceBase, time.Now())
	chatReq, err := buildAmpChatRequest(llmReq, hostname, wsPath, projectDisplay)
	if err != nil {
		return nil, err
	}
	if chatReq.SessionKey == "" {
		if sid, ok := shared.GetSessionID(ctx); ok && strings.TrimSpace(sid) != "" {
			chatReq.SessionKey = strings.TrimSpace(sid)
		}
	}
	body, err := json.Marshal(chatReq)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal amp request: %w", err)
	}
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	headers.Set("User-Agent", t.tokens.UserAgent())
	t.tokens.ApplyAmpHeaders(headers)

	return &httpclient.Request{
		Method:                  http.MethodPost,
		URL:                     t.baseURL + "/api/thread-actors",
		Headers:                 headers,
		Body:                    body,
		JSONBody:                body,
		ContentType:             "application/json",
		APIFormat:               llm.APIFormatAmpThread.String(),
		SkipInboundHeaderFilter: func(string) bool { return true },
	}, nil
}

func (t *OutboundTransformer) TransformResponse(_ context.Context, httpResp *httpclient.Response) (*llm.Response, error) {
	if httpResp == nil {
		return nil, errors.New("amp response is nil")
	}
	var resp llm.Response
	if err := json.Unmarshal(httpResp.Body, &resp); err != nil {
		return nil, fmt.Errorf("failed to decode aggregated amp response: %w", err)
	}
	return &resp, nil
}

func (t *OutboundTransformer) TransformStream(_ context.Context, req *httpclient.Request, stream streams.Stream[*httpclient.StreamEvent]) (streams.Stream[*llm.Response], error) {
	model := ""
	if req != nil && len(req.Body) > 0 {
		var parsed ampChatRequest
		if json.Unmarshal(req.Body, &parsed) == nil {
			model = parsed.Model
		}
	}
	return newAmpEventStream(model, stream), nil
}

func (t *OutboundTransformer) AggregateStreamChunks(_ context.Context, req *httpclient.Request, chunks []*httpclient.StreamEvent) ([]byte, llm.ResponseMeta, error) {
	model := ""
	if req != nil && len(req.Body) > 0 {
		var parsed ampChatRequest
		if json.Unmarshal(req.Body, &parsed) == nil {
			model = parsed.Model
		}
	}
	resp, ampMeta, meta, err := aggregateEventsWithMeta(model, chunks, false)
	if err != nil {
		return nil, llm.ResponseMeta{}, err
	}
	body, err := marshalAggregatedResponse(resp, ampMeta)
	if err != nil {
		return nil, llm.ResponseMeta{}, fmt.Errorf("failed to marshal aggregated amp response: %w", err)
	}
	return body, meta, nil
}

func (t *OutboundTransformer) TransformError(_ context.Context, httpErr *httpclient.Error) *llm.ResponseError {
	if httpErr == nil {
		return nil
	}
	msg := strings.TrimSpace(string(httpErr.Body))
	if msg == "" {
		msg = httpErr.Error()
	}
	if len(msg) > 512 {
		msg = msg[:512] + "..."
	}
	status := httpErr.StatusCode
	if status == 0 {
		status = http.StatusBadGateway
	}
	return &llm.ResponseError{
		StatusCode: status,
		Detail: llm.ErrorDetail{
			Message: msg,
			Type:    "upstream_error",
		},
	}
}

func (t *OutboundTransformer) CustomizeExecutor(base pipeline.Executor) pipeline.Executor {
	return &ampExecutor{transformer: t, base: base}
}

type ampExecutor struct {
	transformer *OutboundTransformer
	base        pipeline.Executor
}

func (e *ampExecutor) pausedError(reason string) *llm.ResponseError {
	switch reason {
	case PauseReasonSubscriptionQuota:
		return &llm.ResponseError{
			StatusCode: http.StatusTooManyRequests,
			Detail: llm.ErrorDetail{
				Message: "Amp channel is temporarily paused because the linked subscription reached its usage limit",
				Type:    "rate_limit_error",
				Code:    PauseReasonSubscriptionQuota,
			},
		}
	case PauseReasonInsufficientCredits:
		return &llm.ResponseError{
			StatusCode: http.StatusPaymentRequired,
			Detail: llm.ErrorDetail{
				Message: "Amp channel is temporarily paused due to insufficient credits",
				Type:    "insufficient_quota",
				Code:    PauseReasonInsufficientCredits,
			},
		}
	case PauseReasonProviderAuth:
		return &llm.ResponseError{
			StatusCode: http.StatusUnauthorized,
			Detail: llm.ErrorDetail{
				Message: "Amp channel is temporarily paused due to upstream provider authentication failure",
				Type:    "authentication_error",
				Code:    PauseReasonProviderAuth,
			},
		}
	default:
		if reason == "" {
			reason = PauseReasonPaidCreditFallback
		}
		return &llm.ResponseError{
			StatusCode: http.StatusServiceUnavailable,
			Detail: llm.ErrorDetail{
				Message: "Amp channel is temporarily paused by paid-credit fallback protection",
				Type:    "channel_paused",
				Code:    reason,
			},
		}
	}
}

func (e *ampExecutor) Do(ctx context.Context, req *httpclient.Request) (*httpclient.Response, error) {
	var capturedHeaders http.Header
	reqClone := *req
	origOnHeaders := req.OnResponseHeaders
	reqClone.OnResponseHeaders = func(hctx context.Context, hdr http.Header) {
		capturedHeaders = hdr.Clone()
		if origOnHeaders != nil {
			origOnHeaders(hctx, hdr)
		}
	}

	stream, err := e.DoStream(ctx, &reqClone)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stream.Close() }()

	var events []*httpclient.StreamEvent
	for stream.Next() {
		events = append(events, stream.Current())
	}
	if err := stream.Err(); err != nil {
		return nil, err
	}

	model := ""
	if len(req.Body) > 0 {
		var parsed ampChatRequest
		if json.Unmarshal(req.Body, &parsed) == nil {
			model = parsed.Model
		}
	}

	resp, ampMeta, _, err := aggregateEventsWithMeta(model, events, true)
	if err != nil {
		return nil, err
	}
	body, err := marshalAggregatedResponse(resp, ampMeta)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal amp response: %w", err)
	}
	if capturedHeaders == nil {
		capturedHeaders = make(http.Header)
	}
	capturedHeaders.Set("Content-Type", "application/json")

	return &httpclient.Response{
		StatusCode: http.StatusOK,
		Headers:    capturedHeaders,
		Body:       body,
		Request:    req,
	}, nil
}

func (e *ampExecutor) DoStream(ctx context.Context, req *httpclient.Request) (streams.Stream[*httpclient.StreamEvent], error) {
	if req == nil || len(req.Body) == 0 {
		return nil, errors.New("amp request body is empty")
	}
	var chatReq ampChatRequest
	if err := json.Unmarshal(req.Body, &chatReq); err != nil {
		return nil, fmt.Errorf("decode amp request: %w", err)
	}
	if e.transformer.isModelPaused != nil {
		if paused, reason := e.transformer.isModelPaused(chatReq.Model); paused {
			return nil, e.pausedError(reason)
		}
	} else if e.transformer.isPaused != nil && e.transformer.isPaused() {
		return nil, e.pausedError(PauseReasonPaidCreditFallback)
	}

	// Build a client using the executor's proxy-aware httpClient when available.
	client := e.transformer.client
	if hc, ok := e.base.(*httpclient.HttpClient); ok && hc != nil {
		client = NewClient(e.transformer.tokens, hc)
	}

	toolSig := computeToolSignature(chatReq.Tools)
	ephemeral := isEphemeralAuxRequest(&chatReq)
	hostname := chatReq.Environment.Hostname
	wsPath := chatReq.Environment.WorkingDirectory
	projectDisplay := chatReq.Environment.ProjectDisplay
	if hostname == "" || wsPath == "" {
		hostname, wsPath, projectDisplay = ResolveBootstrapEnv(e.transformer.hostname, e.transformer.workspaceBase, time.Now())
	}

	pt, trail, reused := e.transformer.pool.checkout(chatReq.Model, chatReq.SystemPrompt, toolSig, chatReq.SessionKey, chatReq.Messages, ephemeral)
	sessionMode := "new"
	importedHistory := false
	importedAutoStarts := false
	reattachedThisTurn := false
	turnResumeVersion := 0
	priorAssistantMsgID := ""

	ta := buildAmpThreadAgent(&chatReq)

	if reused {
		sessionMode = "reused"
		turnResumeVersion = pt.resumeVersion
		priorAssistantMsgID = pt.lastAssistantMessageID
		if pt.hostname != "" {
			hostname = pt.hostname
		}
		if pt.workspacePath != "" {
			wsPath = pt.workspacePath
		}
		if pt.projectDisplay != "" {
			projectDisplay = pt.projectDisplay
		}
		if !pt.isSessionAlive() {
			if pt.threadID != "" {
				reattachedSess, rerr := attachAndBootstrapSession(
					ctx, client, pt.threadID, ta, &chatReq, hostname, wsPath, projectDisplay, pt.pendingToolIDs,
				)
				if rerr != nil && IsReconnectableDialError(rerr) && ctx.Err() == nil {
					if maxAttempts := int(wsReconnectMaxAttempts.Load()); maxAttempts > 1 {
						reattachedSess, _, rerr = reconnectSessionForTurn(
							ctx, client, pt.threadID, ta, &chatReq,
							hostname, wsPath, projectDisplay,
							0, true, pt.pendingToolIDs,
							1, maxAttempts,
						)
					}
				}
				if errors.Is(rerr, errLeaseRevoked) {
					pt.mu.Unlock()
					return nil, rerr
				}
				if rerr == nil {
					pt.session = reattachedSess
					sessionMode = "reattached"
					reattachedThisTurn = true
				} else {
					slog.Warn("amp pooled thread re-attach failed; falling back to new thread",
						"thread_id", pt.threadID,
						"error", rerr,
					)
					pt.session = nil
					pt.mu.Unlock()
					pt = nil
					reused = false
					sessionMode = "new"
					turnResumeVersion = 0
					priorAssistantMsgID = ""
				}
			} else {
				pt.session = nil
				pt.mu.Unlock()
				pt = nil
				reused = false
				sessionMode = "new"
				turnResumeVersion = 0
				priorAssistantMsgID = ""
			}
		}
		if reused && pt.session != nil && pt.session.ResumeVersion() > turnResumeVersion {
			turnResumeVersion = pt.session.ResumeVersion()
		}
	}

	if !reused {
		// Create a fresh private threadActor with custom agent-definition.
		creds, err := client.CreateOrAttachThreadActor(ctx, CreateThreadActorRequest{
			ExecutorType: "local-client",
			ThreadAgent:  ta,
			ThreadMeta: &ThreadMeta{
				Visibility:     "private",
				SharedGroupIDs: []string{},
			},
		})
		if err != nil {
			return nil, err
		}

		// Cold-start multi-turn history: natively import prior turns via POST /import.
		resumeVersion := 0
		if len(chatReq.Messages) > 1 {
			lastMsg := chatReq.Messages[len(chatReq.Messages)-1]
			prevMsg := chatReq.Messages[len(chatReq.Messages)-2]
			var toImport []ampMessage
			switch {
			case lastMsg.Role == "user" && prevMsg.Role == "assistant":
				// Safe split: toImport ends strictly on "assistant", so Amp does NOT
				// auto-start inference during POST /import; we then send lastMsg via
				// client_append_user_msg (which also supports native archiveAfterTurn).
				toImport = chatReq.Messages[:len(chatReq.Messages)-1]
				importedAutoStarts = false
			case lastMsg.Role == "tool" || (lastMsg.Role == "user" && prevMsg.Role == "tool"):
				// Trailing tool_result (optionally followed by a user interjection or /btw prompt):
				// import the full conversation so buildImportMessages merges trailing [tool_result..., user?]
				// into ONE Amp user message. Amp automatically starts inference upon executor bootstrap,
				// so we must neither drain early deltas nor send a duplicate/synthetic append_user_msg.
				toImport = chatReq.Messages
				importedAutoStarts = true
			case lastMsg.Role == "assistant":
				toImport = chatReq.Messages
				importedAutoStarts = false
			default:
				toImport = chatReq.Messages
				importedAutoStarts = true
			}
			if importMsgs, ok := buildImportMessages(toImport); ok && len(importMsgs) > 0 {
				status, respBody, ierr := client.ImportThreadMessages(ctx, creds, map[string]any{
					"id":        creds.ThreadID,
					"v":         len(importMsgs),
					"agentMode": chatReq.Model,
					"messages":  importMsgs,
				})
				if ierr == nil && status >= 200 && status < 300 {
					importedHistory = true
					resumeVersion = len(importMsgs)
					var importResp struct {
						ImportedMessages int `json:"importedMessages"`
					}
					if json.Unmarshal(respBody, &importResp) == nil && importResp.ImportedMessages > 0 {
						resumeVersion = importResp.ImportedMessages
					}
					sessionMode = "imported"
				} else {
					importedAutoStarts = false
					snippet := strings.TrimSpace(string(respBody))
					if len(snippet) > 200 {
						snippet = snippet[:200] + "..."
					}
					slog.Warn("amp POST /import failed; falling back to transcript",
						"thread_id", creds.ThreadID,
						"status", status,
						"error", ierr,
						"body", snippet,
					)
				}
			} else {
				importedAutoStarts = false
			}
		}

		sess, err := DialThreadSession(ctx, client, creds)
		if err != nil {
			return nil, err
		}
		if err := sess.ExecutorBootstrap(ctx, BootstrapOptions{
			ThreadAgent:    ta,
			Tools:          chatReq.Tools,
			Workspace:      wsPath,
			ProjectDisplay: projectDisplay,
			Hostname:       hostname,
		}); err != nil {
			_ = sess.Close()
			return nil, fmt.Errorf("amp executor_bootstrap failed: %w", err)
		}
		if _, err := sess.Resume(ctx, resumeVersion); err != nil {
			_ = sess.Close()
			return nil, fmt.Errorf("amp client_resume failed: %w", err)
		}
		if importedHistory && !importedAutoStarts {
			_ = sess.DrainStaleEvents(ctx, nil)
		}
		if chatReq.Temperature != nil {
			_ = sess.UpdateThreadSettings(ctx, map[string]any{
				"anthropic.temperature": *chatReq.Temperature,
			})
		}
		turnResumeVersion = resumeVersion
		if sv := sess.ResumeVersion(); sv > turnResumeVersion {
			turnResumeVersion = sv
		}

		pt = &PooledThread{
			threadID:       creds.ThreadID,
			session:        sess,
			client:         client,
			model:          chatReq.Model,
			system:         chatReq.SystemPrompt,
			toolSig:        toolSig,
			sessionKey:     chatReq.SessionKey,
			hostname:       hostname,
			workspacePath:  wsPath,
			projectDisplay: projectDisplay,
			resumeVersion:  turnResumeVersion,
			ephemeral:      ephemeral,
			pendingToolIDs: make(map[string]struct{}),
			lastUsed:       time.Now(),
		}
		pt.mu.Lock()
	}

	threadID := pt.session.ThreadID()
	threadURL := e.transformer.baseURL + "/threads/" + threadID
	costURL := threadURL + "/usage"
	created := time.Now().Unix()

	// Dispatch the next turn into threadActor (with CLI-style reconnect + idempotent replay on
	// dead pooled sockets, actor.stopped, ACTOR_STOPPING, AUTHORIZATION_EXPIRED, or -32603).
	// For tool-less ephemeral turns sent via client_append_user_msg, delegate archival directly to Amp via archiveAfterTurn.
	archiveViaRPC := ephemeral && len(chatReq.Tools) == 0
	archivedByRPC := false
	submittedToolIDs := make(map[string]struct{})
	sentToolResults := make(map[string]bool)
	turnUserMsgID := NewMessageID()

	var matchingTools []ampMessage
	if reused && len(pt.pendingToolIDs) > 0 {
		for _, tm := range trail {
			if tm.Role != "tool" || tm.ToolCallID == "" {
				continue
			}
			if _, pending := pt.pendingToolIDs[tm.ToolCallID]; !pending {
				continue
			}
			matchingTools = append(matchingTools, tm)
			submittedToolIDs[tm.ToolCallID] = struct{}{}
		}
		if len(matchingTools) > 0 {
			// Fold trailing text-only <system-reminder>/<system-notice>/<irc> envelopes into the last
			// tool result so the live thread receives the notice in the same turn without splitting
			// or queuing a phantom follow-up turn.
			if mergedUser, ok := mergeAmpUserMessages(trail); ok && len(mergedUser.Images) == 0 && mergedUser.Text != "" {
				lastIdx := len(matchingTools) - 1
				if matchingTools[lastIdx].Text != "" {
					matchingTools[lastIdx].Text += "\n\n" + mergedUser.Text
				} else {
					matchingTools[lastIdx].Text = mergedUser.Text
				}
			}
		}
	}

	dispatchOnce := func(drainStale bool) error {
		if reused {
			if drainStale {
				if err := pt.session.DrainStaleEvents(ctx, pt.pendingToolIDs); err != nil {
					return err
				}
			}
			if len(matchingTools) > 0 {
				for _, tm := range matchingTools {
					if sentToolResults[tm.ToolCallID] {
						continue
					}
					if err := pt.session.SendToolResult(ctx, tm.ToolCallID, tm.Text, tm.IsError); err != nil {
						return fmt.Errorf("amp send tool result failed: %w", err)
					}
					sentToolResults[tm.ToolCallID] = true
				}
				return nil
			}
			if mergedUser, ok := mergeAmpUserMessages(trail); ok {
				_, err := pt.session.AppendUserMessageWithID(ctx, turnUserMsgID, buildUserContentBlocks(mergedUser), "", archiveViaRPC)
				if err == nil {
					archivedByRPC = archiveViaRPC
				}
				return err
			}
			last := trail[len(trail)-1]
			_, err := pt.session.AppendUserMessageWithID(ctx, turnUserMsgID, buildUserContentBlocks(last), "", archiveViaRPC)
			if err == nil {
				archivedByRPC = archiveViaRPC
			}
			return err
		}

		if importedHistory {
			if importedAutoStarts {
				// Amp automatically initiated the turn for the imported trailing user/tool_result message.
				return nil
			}
			last := chatReq.Messages[len(chatReq.Messages)-1]
			if last.Role == "assistant" {
				_, err := pt.session.AppendUserMessageWithID(ctx, turnUserMsgID, []map[string]any{
					{"type": "text", "text": "Continue."},
				}, "", archiveViaRPC)
				if err == nil {
					archivedByRPC = archiveViaRPC
				}
				return err
			}
			_, err := pt.session.AppendUserMessageWithID(ctx, turnUserMsgID, buildUserContentBlocks(last), "", archiveViaRPC)
			if err == nil {
				archivedByRPC = archiveViaRPC
			}
			return err
		}

		if len(chatReq.Messages) == 1 {
			_, err := pt.session.AppendUserMessageWithID(ctx, turnUserMsgID, buildUserContentBlocks(chatReq.Messages[0]), "", archiveViaRPC)
			if err == nil {
				archivedByRPC = archiveViaRPC
			}
			return err
		}

		// Fallback if POST /import failed on cold-start multi-turn request.
		transcript := formatHistoryFallback(chatReq.Messages)
		_, err := pt.session.AppendUserMessageWithID(ctx, turnUserMsgID, []map[string]any{{"type": "text", "text": transcript}}, "", archiveViaRPC)
		if err == nil {
			archivedByRPC = archiveViaRPC
		}
		return err
	}

	dispatchErr := func() error {
		maxDispatchReconnects := int(wsReconnectMaxAttempts.Load())
		if maxDispatchReconnects < 0 {
			maxDispatchReconnects = 0
		}
		var err error
		for attempt := 0; ; {
			err = dispatchOnce(reused && (attempt == 0 || len(matchingTools) > 0))
			if pt.session != nil && pt.session.ResumeVersion() > turnResumeVersion {
				turnResumeVersion = pt.session.ResumeVersion()
			}
			if err == nil {
				for tid := range submittedToolIDs {
					delete(pt.pendingToolIDs, tid)
				}
				return nil
			}
			if errors.Is(err, errLeaseRevoked) || ctx.Err() != nil || pt.threadID == "" {
				return err
			}

			firstReusedDeadRetry := reused && !reattachedThisTurn && attempt == 0
			reconnectable := IsReconnectableSessionError(err)
			if !firstReusedDeadRetry && (!reconnectable || attempt >= maxDispatchReconnects) {
				return err
			}

			oldSess := pt.session
			pt.session = nil
			if oldSess != nil {
				_ = oldSess.Close()
			}

			var (
				newSess *ThreadSession
				rerr    error
			)
			// When reconnecting after a live socket closed/stopped mid-dispatch, resume from
			// turnResumeVersion (unless reused without a tracked seq yet) so any already-committed
			// turn output is replayed instead of skipped.
			useCredsVer := firstReusedDeadRetry && (!reconnectable || turnResumeVersion == 0)
			ackIDs := pt.pendingToolIDs
			if len(matchingTools) == 0 {
				ackIDs = nil
			}
			if firstReusedDeadRetry {
				newSess, rerr = attachAndBootstrapSessionWithOptions(
					ctx, client, pt.threadID, ta, &chatReq,
					hostname, wsPath, projectDisplay,
					turnResumeVersion, useCredsVer, ackIDs,
				)
				attempt++
				if rerr != nil && IsReconnectableDialError(rerr) && attempt < maxDispatchReconnects {
					newSess, attempt, rerr = reconnectSessionForTurn(
						ctx, client, pt.threadID, ta, &chatReq,
						hostname, wsPath, projectDisplay,
						turnResumeVersion, useCredsVer, ackIDs,
						attempt, maxDispatchReconnects,
					)
				}
			} else {
				newSess, attempt, rerr = reconnectSessionForTurn(
					ctx, client, pt.threadID, ta, &chatReq,
					hostname, wsPath, projectDisplay,
					turnResumeVersion, useCredsVer, ackIDs,
					attempt, maxDispatchReconnects,
				)
			}
			if errors.Is(rerr, errLeaseRevoked) {
				return rerr
			}
			if rerr != nil {
				return err
			}
			pt.session = newSess
			sessionMode = "reattached"
			reattachedThisTurn = true
		}
	}()
	// Emit synthetic X-Amp-* headers immediately (after any re-attach upgrade) so even failed executions record the thread link.
	syntheticHeaders := buildAmpSyntheticHeaders(threadID, threadURL, costURL, sessionMode, hostname, wsPath, "", nil)
	if req.OnResponseHeaders != nil {
		req.OnResponseHeaders(ctx, syntheticHeaders)
	}
	if dispatchErr != nil {
		sess := pt.session
		pt.session = nil
		pt.mu.Unlock()
		if sess != nil {
			_ = sess.Close()
		}
		return nil, dispatchErr
	}

	ch := make(chan *httpclient.StreamEvent, 128)
	finishRead := make(chan struct{})
	streamCtx, streamCancel := context.WithCancel(ctx)
	send := func(event *httpclient.StreamEvent) bool {
		select {
		case ch <- event:
			return true
		case <-streamCtx.Done():
			return false
		}
	}

	ch <- makeAmpStreamEvent(ampEventMeta, ampMetaPayload{
		ThreadID:         threadID,
		ThreadURL:        threadURL,
		CostBreakdownURL: costURL,
		SessionMode:      sessionMode,
		Hostname:         hostname,
		WorkingDirectory: wsPath,
		ProjectDisplay:   projectDisplay,
		RequestedModel:   chatReq.Model,
		CustomToolNames:  chatReq.CustomToolNames,
		Created:          created,
	})

	go func() {
		owned := true
		defer func() {
			if r := recover(); r != nil {
				slog.Error("amp turn streaming goroutine panic", "thread_id", threadID, "panic", r)
				select {
				case ch <- makeAmpStreamEvent(ampEventError, ampErrorPayload{Message: fmt.Sprintf("internal amp stream panic: %v", r)}):
				default:
				}
			}
			if owned {
				sess := pt.session
				pt.session = nil
				pt.mu.Unlock()
				if sess != nil {
					_ = sess.Close()
				}
			}
			close(ch)
		}()

		turnCB := &StreamCallbacks{
			OnTextDelta: func(text string) {
				send(makeAmpStreamEvent(ampEventDelta, ampDeltaPayload{Text: text}))
			},
			OnThinkingDelta: func(thinking string) {
				send(makeAmpStreamEvent(ampEventDelta, ampDeltaPayload{Thinking: thinking}))
			},
			OnSignature: func(sig string) {
				send(makeAmpStreamEvent(ampEventDelta, ampDeltaPayload{Signature: sig}))
			},
			OnToolCallDelta: func(index int, id, name, argsDelta string) {
				send(makeAmpStreamEvent(ampEventToolCall, ampToolCallPayload{
					Index:     index,
					ID:        id,
					Name:      name,
					Arguments: argsDelta,
				}))
			},
			IgnoreToolIDs: submittedToolIDs,
		}
		acc := newTurnAccumulator(turnCB)
		maxReconnects := int(wsReconnectMaxAttempts.Load())
		if maxReconnects < 0 {
			maxReconnects = 0
		}

		var (
			turn *TurnResult
			err  error
		)
		for attempt := 0; ; {
			turn, err = pt.session.waitTurnWithAccumulator(streamCtx, turnCB, acc)
			if pt.session != nil && pt.session.ResumeVersion() > turnResumeVersion {
				turnResumeVersion = pt.session.ResumeVersion()
			}
			if err == nil || streamCtx.Err() != nil {
				break
			}
			if !IsReconnectableSessionError(err) || threadID == "" || attempt >= maxReconnects {
				break
			}

			oldSess := pt.session
			pt.session = nil
			if oldSess != nil {
				_ = oldSess.Close()
			}
			acc.prepareForReconnect()
			if priorAssistantMsgID != "" {
				if acc.ignoredMessages == nil {
					acc.ignoredMessages = make(map[string]struct{}, 1)
				}
				acc.ignoredMessages[priorAssistantMsgID] = struct{}{}
			}

			slog.Warn("amp thread session closed mid-turn; reconnecting and resuming",
				"thread_id", threadID,
				"attempt", attempt+1,
				"max_attempts", maxReconnects,
				"resume_version", turnResumeVersion,
				"error", err,
			)

			newSess, usedAttempts, rerr := reconnectSessionForTurn(
				streamCtx, client, threadID, ta, &chatReq,
				hostname, wsPath, projectDisplay,
				turnResumeVersion, false, nil,
				attempt, maxReconnects,
			)
			attempt = usedAttempts
			if rerr != nil {
				err = fmt.Errorf("%w (reconnect failed after %d attempt(s): %v)", err, attempt, rerr)
				break
			}
			pt.session = newSess
			sessionMode = "reattached"
		}
		if streamCtx.Err() != nil {
			return
		}
		if err != nil {
			errPayload := ampErrorPayload{Message: err.Error()}
			var actorErr *ActorError
			if errors.As(err, &actorErr) {
				errPayload.Code = actorErr.Code
				errPayload.StatusCode = actorErr.StatusCode
				errPayload.ErrorType = actorErr.ErrorType
				providerFamily := actorErr.ProviderFamily
				if providerFamily == "" && (actorErr.PauseReason == PauseReasonSubscriptionQuota || actorErr.PauseReason == PauseReasonProviderAuth) {
					providerFamily = ModelProviderFamily(chatReq.Model)
				}
				if actorErr.PauseReason != "" && e.transformer.onSubscriptionError != nil {
					e.transformer.onSubscriptionError(context.WithoutCancel(ctx), SubscriptionErrorEvent{
						ThreadID:       threadID,
						Model:          chatReq.Model,
						ProviderFamily: providerFamily,
						Code:           actorErr.Code,
						Message:        actorErr.Message,
						StatusCode:     actorErr.StatusCode,
						PauseReason:    actorErr.PauseReason,
						RetryAfter:     actorErr.RetryAfter,
					})
				}
			}
			send(makeAmpStreamEvent(ampEventError, errPayload))
			// Delete brand-new thread that failed immediately before producing any reply so failed
			// upstream calls do not leave orphaned Error threads cluttering Amp Web UI.
			if !reused && threadID != "" {
				delCtx, delCancel := context.WithTimeout(context.WithoutCancel(ctx), enrichmentTimeout)
				if derr := client.DeleteThread(delCtx, threadID); derr != nil {
					slog.Warn("amp delete failed new thread error", "thread_id", threadID, "error", derr)
				}
				delCancel()
			}
			return
		}

		// A buffered send is not a handoff: the consumer may close halfway through
		// the tool group. Keep ownership until it reads the finish marker.
		rawUpstream := ""
		if turn.Usage != nil {
			rawUpstream = turn.Usage.Model
		}
		if !send(makeAmpStreamEvent(ampEventFinish, ampFinishPayload{
			MessageID:     turn.MessageID,
			UpstreamModel: NormalizeUpstreamModel(chatReq.Model, rawUpstream),
			RawUpstream:   rawUpstream,
			StopReason:    turn.StopReason,
			Usage:         turn.Usage,
		})) {
			return
		}
		select {
		case <-finishRead:
		case <-streamCtx.Done():
			return
		}
		if streamCtx.Err() != nil {
			return
		}

		// Record assistant message in conversation history and return live thread to pool.
		assistantMsg := ampMessage{
			Role:      "assistant",
			Text:      turn.Text,
			Thinking:  turn.Thinking,
			Signature: turn.Signature,
		}
		pt.pendingToolIDs = make(map[string]struct{})
		for _, tc := range turn.ToolCalls {
			assistantMsg.ToolCalls = append(assistantMsg.ToolCalls, ampToolCall{
				ID:        tc.ID,
				Name:      tc.Name,
				Arguments: tc.Args,
			})
			pt.pendingToolIDs[tc.ID] = struct{}{}
		}
		updatedConv := make([]ampMessage, len(chatReq.Messages)+1)
		copy(updatedConv, chatReq.Messages)
		updatedConv[len(chatReq.Messages)] = assistantMsg
		if chatReq.SessionKey != "" {
			pt.sessionKey = chatReq.SessionKey
		}
		if toolSig != "" {
			pt.toolSig = toolSig
		}
		pt.msgCount = len(updatedConv)
		pt.lastMsgHash = canonicalMessageHash(assistantMsg)
		if pt.session != nil && pt.session.ResumeVersion() > turnResumeVersion {
			turnResumeVersion = pt.session.ResumeVersion()
		}
		if turnResumeVersion > pt.resumeVersion {
			pt.resumeVersion = turnResumeVersion
		}
		if turn.MessageID != "" {
			pt.lastAssistantMessageID = turn.MessageID
		}
		pt.ephemeral = ephemeral

		if streamCtx.Err() != nil {
			return
		}
		if ephemeral && turn.StopReason != "tool_calls" {
			// Ephemeral turn finished: release and close WS without polluting main ThreadPool,
			// and archive the thread if archiveAfterTurn was not already passed on client_append_user_msg.
			sess := pt.session
			pt.session = nil
			owned = false
			pt.mu.Unlock()
			if sess != nil {
				_ = sess.Close()
			}
			if !archivedByRPC {
				archCtx, archCancel := context.WithTimeout(context.WithoutCancel(ctx), enrichmentTimeout)
				if aerr := client.ArchiveThread(archCtx, threadID); aerr != nil {
					slog.Warn("amp archive ephemeral thread failed", "thread_id", threadID, "error", aerr)
				}
				archCancel()
			}
		} else if ephemeral {
			// Ephemeral turn awaiting a read-only tool result: keep only under byToolID (isolated from main pool).
			owned = false
			pt.mu.Unlock()
			e.transformer.pool.Put("ephemeral:"+threadID, "", pt)
		} else {
			nextExactKey := conversationKey(chatReq.Model, chatReq.SystemPrompt, toolSig, updatedConv)
			nextLooseKey := looseConversationKey(chatReq.Model, updatedConv)
			owned = false
			pt.mu.Unlock()
			e.transformer.pool.Put(nextExactKey, nextLooseKey, pt)
		}

		// Optional post-turn enrichment: threadDisplayCostInfo + context-analysis (short timeout, never fails the turn).
		var (
			costInfo        *ThreadDisplayCostInfo
			routingEntries  []ModelRoutingEntry
			billingRoute    string
			paidCreditsUsed bool
			contextAnalysis *ContextAnalysis
		)
		if (e.transformer.includeCostInfo && !ephemeral) || e.transformer.preventPaidCreditFallback {
			cachedCI, lastFetch := pt.getCachedCostInfo()
			if shouldFetchCostInfo(time.Now(), lastFetch, turn.StopReason, e.transformer.preventPaidCreditFallback, e.transformer.pool) {
				enrichCtx, enrichCancel := context.WithTimeout(context.WithoutCancel(ctx), enrichmentTimeout)
				ci, cerr := client.GetThreadDisplayCostInfo(enrichCtx, threadID)
				enrichCancel()
				if cerr == nil && ci != nil {
					pt.setCachedCostInfo(ci, time.Now())
					costInfo = ci
				} else {
					if isCostInfoRateLimitErr(cerr) {
						e.transformer.pool.MarkCostInfoRateLimited(time.Now().Add(costInfoRateLimitCooldown))
						slog.Warn("amp threadDisplayCostInfo rate-limited; cooling down",
							"thread_id", threadID,
							"cooldown", costInfoRateLimitCooldown,
						)
					}
					costInfo = cachedCI
				}
			} else {
				costInfo = cachedCI
			}
			if costInfo != nil {
				routingEntries, billingRoute, paidCreditsUsed = ParseCostInfoRouting(costInfo)
			}
		}
		if e.transformer.includeContextAnalysis && !ephemeral {
			enrichCtx, enrichCancel := context.WithTimeout(context.WithoutCancel(ctx), enrichmentTimeout)
			if ca, cerr := client.GetContextAnalysis(enrichCtx, threadID); cerr == nil && ca != nil {
				contextAnalysis = ca
			}
			enrichCancel()
		}

		var totalCostPtr *float64
		if costInfo != nil {
			totalCostPtr = costInfo.TotalCostUSD
		}
		if req.OnResponseHeaders != nil && (billingRoute != "" || totalCostPtr != nil) {
			req.OnResponseHeaders(ctx, buildAmpSyntheticHeaders(threadID, threadURL, costURL, sessionMode, hostname, wsPath, billingRoute, totalCostPtr))
		}

		if paidCreditsUsed && e.transformer.preventPaidCreditFallback && e.transformer.onPaidCreditFallback != nil {
			totalCost := 0.0
			if costInfo != nil && costInfo.TotalCostUSD != nil {
				totalCost = *costInfo.TotalCostUSD
			} else if costInfo != nil && costInfo.CostBreakdown != nil {
				totalCost = costInfo.CostBreakdown.PaidUSD
			}
			e.transformer.onPaidCreditFallback(context.WithoutCancel(ctx), PaidCreditFallbackEvent{
				ThreadID:     threadID,
				Model:        chatReq.Model,
				BillingRoute: billingRoute,
				TotalCostUSD: totalCost,
			})
		}

		if billingRoute != "" || costInfo != nil || contextAnalysis != nil || len(routingEntries) > 0 || paidCreditsUsed {
			if !send(makeAmpStreamEvent(ampEventEnrichment, ampEnrichmentPayload{
				BillingRoute:    billingRoute,
				PaidCreditsUsed: paidCreditsUsed,
				ModelRouting:    routingEntries,
				CostInfo:        costInfo,
				ContextAnalysis: contextAnalysis,
			})) {
				return
			}
		}
		send(makeAmpStreamEvent(ampEventDone, map[string]any{"ok": true}))
	}()

	return &ampChannelStream{
		ctx:        ctx,
		ch:         ch,
		finishRead: finishRead,
		cancel:     streamCancel,
	}, nil
}

func buildAmpThreadAgent(chatReq *ampChatRequest) *ThreadAgent {
	// Always pass a non-nil []string so JSON encodes "tools":[] (never "tools":null,
	// which Amp's threadAgent Zod schema rejects, and never omitted, which enables built-in tools).
	toolNames := chatReq.ToolNames
	if toolNames == nil {
		toolNames = []string{}
	}
	return &ThreadAgent{
		Type: "custom-agent",
		Definition: &AgentDefinition{
			Kind:                    "agent-definition",
			Model:                   chatReq.Model,
			Instructions:            chatReq.SystemPrompt,
			OmitDefaultSystemPrompt: lo.ToPtr(true),
			Tools:                   toolNames,
			ReasoningEffort:         chatReq.ReasoningEffort,
		},
	}
}

func attachAndBootstrapSession(
	ctx context.Context,
	client *Client,
	threadID string,
	ta *ThreadAgent,
	chatReq *ampChatRequest,
	hostname, wsPath, projectDisplay string,
	ackToolIDs map[string]struct{},
) (*ThreadSession, error) {
	return attachAndBootstrapSessionWithOptions(
		ctx, client, threadID, ta, chatReq,
		hostname, wsPath, projectDisplay,
		0, true, ackToolIDs,
	)
}

func attachAndBootstrapSessionWithOptions(
	ctx context.Context,
	client *Client,
	threadID string,
	ta *ThreadAgent,
	chatReq *ampChatRequest,
	hostname, wsPath, projectDisplay string,
	resumeVersion int,
	useCredsVersion bool,
	ackToolIDs map[string]struct{},
) (*ThreadSession, error) {
	creds, err := client.AttachThreadActor(ctx, threadID, ta)
	if err != nil {
		return nil, fmt.Errorf("amp attach threadActor failed: %w", err)
	}
	sess, err := DialThreadSession(ctx, client, creds)
	if err != nil {
		return nil, err
	}
	if err := sess.ExecutorBootstrap(ctx, BootstrapOptions{
		ThreadAgent:    ta,
		Tools:          chatReq.Tools,
		Workspace:      wsPath,
		ProjectDisplay: projectDisplay,
		Hostname:       hostname,
	}); err != nil {
		_ = sess.Close()
		return nil, fmt.Errorf("amp executor_bootstrap (reattach) failed: %w", err)
	}
	targetVersion := resumeVersion
	if useCredsVersion {
		targetVersion = creds.ThreadVersion
	}
	if _, err := sess.Resume(ctx, targetVersion); err != nil {
		_ = sess.Close()
		return nil, fmt.Errorf("amp client_resume (reattach) failed: %w", err)
	}
	// Between-turn re-attach drains buffered idle events and catches revoked tool leases.
	// Mid-turn reconnect MUST NOT drain eventsCh because client_resume immediately replays
	// in-flight turn output (message_added / tool_lease / error_set) into eventsCh.
	if useCredsVersion || len(ackToolIDs) > 0 {
		if err := sess.DrainStaleEvents(ctx, ackToolIDs); err != nil {
			_ = sess.Close()
			return nil, err
		}
	}
	return sess, nil
}

func reconnectSessionForTurn(
	ctx context.Context,
	client *Client,
	threadID string,
	ta *ThreadAgent,
	chatReq *ampChatRequest,
	hostname, wsPath, projectDisplay string,
	resumeVersion int,
	useCredsVersion bool,
	ackToolIDs map[string]struct{},
	attempt int,
	maxAttempts int,
) (*ThreadSession, int, error) {
	var lastErr error
	for attempt < maxAttempts {
		attempt++
		if delay := nextWSReconnectDelay(attempt); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, attempt, ctx.Err()
			case <-timer.C:
			}
		}
		sess, err := attachAndBootstrapSessionWithOptions(
			ctx, client, threadID, ta, chatReq,
			hostname, wsPath, projectDisplay,
			resumeVersion, useCredsVersion, ackToolIDs,
		)
		if err == nil {
			return sess, attempt, nil
		}
		lastErr = err
		if !IsReconnectableDialError(err) || ctx.Err() != nil {
			return nil, attempt, err
		}
		slog.Warn("amp thread reconnect attempt failed; will retry",
			"thread_id", threadID,
			"attempt", attempt,
			"max_attempts", maxAttempts,
			"error", err,
		)
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("exhausted %d reconnect attempts", maxAttempts)
	}
	return nil, attempt, lastErr
}

func shouldFetchCostInfo(now, lastFetch time.Time, stopReason string, preventFallback bool, pool *ThreadPool) bool {
	if !pool.CanFetchCostInfo(now) {
		return false
	}
	if lastFetch.IsZero() {
		return true
	}
	if stopReason == "tool_calls" {
		interval := costInfoToolTurnMinInterval
		if preventFallback {
			interval = costInfoFallbackToolTurnInterval
		}
		return now.Sub(lastFetch) >= interval
	}
	return now.Sub(lastFetch) >= costInfoFinalTurnMinInterval
}

func isCostInfoRateLimitErr(err error) bool {
	if err == nil {
		return false
	}
	if httpErr, ok := errors.AsType[*httpclient.Error](err); ok {
		if httpErr.StatusCode == http.StatusTooManyRequests {
			return true
		}
		if strings.Contains(strings.ToLower(string(httpErr.Body)), "rate-limit-exceeded") {
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "rate-limit-exceeded") ||
		strings.Contains(msg, "http 429") ||
		strings.Contains(msg, "limited to 60 requests")
}

func buildAmpSyntheticHeaders(threadID, threadURL, costURL, sessionMode, hostname, workingDir, billingRoute string, totalCostUSD *float64) http.Header {
	h := make(http.Header)
	if threadID != "" {
		h.Set("X-Amp-Thread-Id", threadID)
	}
	if threadURL != "" {
		h.Set("X-Amp-Thread-Url", threadURL)
	}
	if costURL != "" {
		h.Set("X-Amp-Cost-Url", costURL)
	}
	if sessionMode != "" {
		h.Set("X-Amp-Session-Mode", sessionMode)
	}
	if hostname != "" {
		h.Set("X-Amp-Hostname", hostname)
	}
	if workingDir != "" {
		h.Set("X-Amp-Working-Directory", workingDir)
	}
	if billingRoute != "" {
		h.Set("X-Amp-Billing-Route", billingRoute)
	}
	if totalCostUSD != nil {
		h.Set("X-Amp-Cost-Usd", fmt.Sprintf("%.4f", *totalCostUSD))
	}
	return h
}

type ampChannelStream struct {
	ctx        context.Context
	ch         <-chan *httpclient.StreamEvent
	finishRead chan struct{}
	cancel     context.CancelFunc
	current    *httpclient.StreamEvent
	seenEnd    bool
	err        error
}

func (s *ampChannelStream) Next() bool {
	ev, ok := <-s.ch
	if !ok {
		if !s.seenEnd && s.ctx != nil && s.ctx.Err() != nil {
			s.err = s.ctx.Err()
		}
		return false
	}
	if ev != nil && ev.Type == ampEventFinish {
		close(s.finishRead)
	}
	if ev != nil && (ev.Type == ampEventDone || ev.Type == ampEventError) {
		s.seenEnd = true
	}
	s.current = ev
	return true
}

func (s *ampChannelStream) Current() *httpclient.StreamEvent { return s.current }
func (s *ampChannelStream) Err() error                       { return s.err }
func (s *ampChannelStream) Close() error {
	s.cancel()
	return nil
}
