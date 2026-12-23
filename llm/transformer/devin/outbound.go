// 职责: Devin Connect-RPC GetChatMessage 的 outbound transformer 与自定义执行器（在线编码、content-policy 重试、401 复核、非流式聚合）。
// 关联文件:
//   llm/transformer/devin/request.go
//   llm/transformer/devin/wire.go
//   llm/transformer/devin/connect.go
//   llm/transformer/devin/decoder.go
//   llm/transformer/devin/stream.go
// 注意事项:
//   TransformRequest 将 JSON ChatRequest 放入 Body 以确保数据库 jsonb 落库与日志可读；
//   真正发往上游时由 devinExecutor 编码为 Connect+protobuf 二进制帧。
//   认证头必须使用原始 "Basic <token>-<token>"（不做 base64），不可改用 httpclient.AuthTypeBasic。
//   非流式请求在执行器内走 DoStream 并聚合成统一 JSON 响应体。

package devin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/auth"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/pipeline"
	"github.com/looplj/axonhub/llm/streams"
	"github.com/looplj/axonhub/llm/transformer"
)

// TokenCheckResult describes the outcome of verifying a suspect 401 via GetUserStatus.
type TokenCheckResult string

const (
	TokenCheckValid   TokenCheckResult = "valid"
	TokenCheckInvalid TokenCheckResult = "invalid"
	TokenCheckUnknown TokenCheckResult = "unknown"
)

// Config configures a Devin outbound transformer.
type Config struct {
	BaseURL          string
	ClientVersion    string
	FallbackMode     FallbackMode
	FallbackCooldown time.Duration
	APIKeyProvider   auth.APIKeyProvider
	SessionState     *SessionState
	// HTTPClient is used for GetUserStatus 401 double-check so proxy and redirect policies apply.
	HTTPClient *httpclient.HttpClient
	// IsPaused reports whether this channel is currently paused; checked before dispatching upstream.
	IsPaused func() bool
	// OnFallback is invoked when a gpt-* reply reports api_provider != 87.
	OnFallback func(ctx context.Context, ev FallbackEvent)
	// OnAccountPause is invoked when upstream returns an account-level pause error (quota / 403 / 402).
	OnAccountPause func(ctx context.Context, classified ClassifiedError)
	// OnTokenVerified is invoked after GetUserStatus double-checks a chat 401/unauthenticated.
	OnTokenVerified func(ctx context.Context, result TokenCheckResult, err error)
	// OnUserStatus is invoked whenever GetUserStatus returns a valid UserStatus (plan/reset timestamps).
	OnUserStatus func(ctx context.Context, status UserStatus)
	// OnReply is invoked when a reply finishes with usage and api_provider metrics.
	OnReply func(ctx context.Context, ev ReplyEvent)
}

// OutboundTransformer implements transformer.Outbound for Devin GetChatMessage.
type OutboundTransformer struct {
	baseURL          string
	chatURL          string
	userStatusURL    string
	clientVersion    string
	fallbackMode     FallbackMode
	fallbackCooldown time.Duration
	apiKeyProvider   auth.APIKeyProvider
	state            *SessionState
	httpClient       *httpclient.HttpClient
	isPaused         func() bool
	onFallback       func(ctx context.Context, ev FallbackEvent)
	onAccountPause   func(ctx context.Context, classified ClassifiedError)
	onTokenVerified  func(ctx context.Context, result TokenCheckResult, err error)
	onUserStatus     func(ctx context.Context, status UserStatus)
	onReply          func(ctx context.Context, ev ReplyEvent)
}

var (
	_ transformer.Outbound               = (*OutboundTransformer)(nil)
	_ pipeline.ChannelCustomizedExecutor = (*OutboundTransformer)(nil)
)

// NewOutboundTransformerWithConfig creates a Devin outbound transformer.
func NewOutboundTransformerWithConfig(cfg *Config) (transformer.Outbound, error) {
	if cfg == nil {
		return nil, errors.New("config is required for Devin transformer")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	if cfg.APIKeyProvider == nil {
		return nil, errors.New("API key provider is required for Devin transformer")
	}
	clientVersion := strings.TrimSpace(cfg.ClientVersion)
	if clientVersion == "" {
		clientVersion = DefaultClientVersion
	}
	mode := cfg.FallbackMode
	if mode != FallbackModeLenient {
		mode = FallbackModeStrict
	}
	cooldown := cfg.FallbackCooldown
	if cooldown <= 0 {
		cooldown = DefaultFallbackCooldown
	}
	state := cfg.SessionState
	if state == nil {
		state = NewSessionState()
	}

	rawBase, rawURL := strings.CutSuffix(baseURL, "##")
	rawBase = strings.TrimRight(rawBase, "/")
	return &OutboundTransformer{
		baseURL:          rawBase,
		chatURL:          transformer.BuildRequestURL(rawBase, "", ChatPath, "", rawURL),
		userStatusURL:    transformer.BuildRequestURL(rawBase, "", UserStatusPath, "", rawURL),
		clientVersion:    clientVersion,
		fallbackMode:     mode,
		fallbackCooldown: cooldown,
		apiKeyProvider:   cfg.APIKeyProvider,
		state:            state,
		httpClient:       cfg.HTTPClient,
		isPaused:         cfg.IsPaused,
		onFallback:       cfg.OnFallback,
		onAccountPause:   cfg.OnAccountPause,
		onTokenVerified:  cfg.OnTokenVerified,
		onUserStatus:     cfg.OnUserStatus,
		onReply:          cfg.OnReply,
	}, nil
}

func (t *OutboundTransformer) APIFormat() llm.APIFormat {
	return llm.APIFormatDevinChat
}

// AllowPassThroughBody explicitly disables body pass-through because Devin uses
// Connect-RPC binary protobuf rather than the inbound JSON protocol.
func (t *OutboundTransformer) AllowPassThroughBody(_ context.Context, _ *llm.Request, _ *httpclient.Request) bool {
	return false
}

// skipAllInboundHeaders prevents MergeInboundRequest and PassThroughUserAgent from
// leaking client/gateway headers onto Devin Connect-RPC requests.
func skipAllInboundHeaders(_ string) bool {
	return true
}

func newSentryTrace() string {
	traceHex, err1 := randomHex(16)
	spanHex, err2 := randomHex(8)
	if err1 != nil || err2 != nil {
		return ""
	}
	return traceHex + "-" + spanHex + "-1"
}

// devinChatHeaders builds the exact Connect-RPC header allowlist matching cpr-devin chat_http_request.
func devinChatHeaders(token, sentryTrace string) http.Header {
	headers := make(http.Header, 6)
	headers.Set("Content-Type", "application/connect+proto")
	headers.Set("Connect-Protocol-Version", "1")
	headers.Set("Accept", "*/*")
	if token != "" {
		// Raw Basic token pair without base64, matching the official Devin CLI.
		headers.Set("Authorization", "Basic "+token+"-"+token)
	}
	if sentryTrace != "" {
		headers.Set("Sentry-Trace", sentryTrace)
	}
	return headers
}

type devinLoggedRequest struct {
	Protocol         string                      `json:"protocol"`
	Endpoint         string                      `json:"endpoint"`
	Model            string                      `json:"model"`
	ModelUID         string                      `json:"model_uid"`
	ReasoningEffort  string                      `json:"reasoning_effort,omitempty"`
	PlanBilled       bool                        `json:"plan_billed"`
	FallbackMode     FallbackMode                `json:"fallback_mode"`
	SystemInUser     bool                        `json:"system_in_user,omitempty"`
	ClientMetadata   devinLoggedClientMetadata   `json:"client_metadata"`
	GenerationConfig devinLoggedGenerationConfig `json:"generation_config"`
	SystemPrompt     string                      `json:"system_prompt"`
	ToolChoice       *ToolChoice                 `json:"tool_choice,omitempty"`
	Prompts          []devinLoggedPrompt         `json:"prompts"`
	Tools            []devinLoggedTool           `json:"tools,omitempty"`
	MaxTokens        uint64                      `json:"max_tokens"`
	CacheKey         string                      `json:"cache_key"`
	SessionID        string                      `json:"session_id,omitempty"`
	PolicyKey        string                      `json:"policy_key,omitempty"`
	TurnIndex        uint64                      `json:"turn_index"`
	JSONOutput       bool                        `json:"json_output,omitempty"`
	JSONCheck        *JSONCheck                  `json:"json_check,omitempty"`
	Compaction       bool                        `json:"compaction,omitempty"`
	ToolRoutes       []ToolRouteKV               `json:"tool_routes,omitempty"`
}

type devinLoggedPrompt struct {
	ID              string             `json:"id"`
	Role            string             `json:"role"`
	Source          uint64             `json:"source"`
	CacheBreakpoint bool               `json:"cache_breakpoint,omitempty"`
	Text            string             `json:"text,omitempty"`
	ToolCalls       []WireToolCall     `json:"tool_calls,omitempty"`
	ToolCallID      string             `json:"tool_call_id,omitempty"`
	Images          []devinLoggedImage `json:"images,omitempty"`
	Thinking        string             `json:"thinking,omitempty"`
	Signature       wireBytes          `json:"signature,omitempty"`
	SignatureType   string             `json:"signature_type,omitempty"`
}

type devinLoggedImage struct {
	MIME      string `json:"mime"`
	DataBytes int    `json:"data_bytes"`
}

type devinLoggedTool struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Parameters  any    `json:"parameters,omitempty"`
}

type devinLoggedClientMetadata struct {
	ClientName     string `json:"client_name"`
	ClientVersion  string `json:"client_version"`
	Lang           string `json:"lang"`
	OS             string `json:"os"`
	Channel        string `json:"channel"`
	FingerprintLen int    `json:"fingerprint_len"`
}

type devinLoggedGenerationConfig struct {
	MaxTokens   uint64  `json:"max_tokens"`
	Temperature float64 `json:"temperature"`
	TopK        uint64  `json:"top_k"`
	TopP        float64 `json:"top_p"`
}

func (t *OutboundTransformer) buildLoggedRequest(chatReq *ChatRequest) devinLoggedRequest {
	lastIdx := len(chatReq.Prompts) - 1
	prompts := make([]devinLoggedPrompt, len(chatReq.Prompts))
	for i, wp := range chatReq.Prompts {
		var imgs []devinLoggedImage
		if len(wp.Turn.Images) > 0 {
			imgs = make([]devinLoggedImage, len(wp.Turn.Images))
			for j, im := range wp.Turn.Images {
				imgs[j] = devinLoggedImage{
					MIME:      im.MIME,
					DataBytes: len(im.Data),
				}
			}
		}
		prompts[i] = devinLoggedPrompt{
			ID:              wp.ID,
			Role:            SourceRole(wp.Turn.Source),
			Source:          wp.Turn.Source,
			CacheBreakpoint: i == lastIdx || wp.Turn.CacheBreakpoint,
			Text:            wp.Turn.Text,
			ToolCalls:       wp.Turn.ToolCalls,
			ToolCallID:      wp.Turn.ToolCallID,
			Images:          imgs,
			Thinking:        wp.Turn.Thinking,
			Signature:       wireBytes(wp.Turn.Signature),
			SignatureType:   wp.Turn.SignatureType,
		}
	}

	var tools []devinLoggedTool
	if len(chatReq.Tools) > 0 {
		tools = make([]devinLoggedTool, len(chatReq.Tools))
		for i, tool := range chatReq.Tools {
			var params any
			if tool.Parameters != "" {
				if json.Valid([]byte(tool.Parameters)) {
					params = json.RawMessage(tool.Parameters)
				} else {
					params = tool.Parameters
				}
			}
			tools[i] = devinLoggedTool{
				Name:        tool.Name,
				Description: tool.Description,
				Parameters:  params,
			}
		}
	}

	return devinLoggedRequest{
		Protocol:        "connect+proto",
		Endpoint:        ChatPath,
		Model:           chatReq.Model,
		ModelUID:        chatReq.ModelUID,
		ReasoningEffort: chatReq.ReasoningEffort,
		PlanBilled:      chatReq.PlanBilled,
		FallbackMode:    t.fallbackMode,
		SystemInUser:    t.state != nil && t.state.SystemInUser(chatReq.PolicyKey),
		ClientMetadata: devinLoggedClientMetadata{
			ClientName:     clientName,
			ClientVersion:  t.clientVersion,
			Lang:           clientLang,
			OS:             clientOSLinux,
			Channel:        clientChannel,
			FingerprintLen: 732,
		},
		GenerationConfig: devinLoggedGenerationConfig{
			MaxTokens:   chatReq.MaxTokens,
			Temperature: 1.0,
			TopK:        40,
			TopP:        0.95,
		},
		SystemPrompt: chatReq.SystemPrompt,
		ToolChoice:   chatReq.ToolChoice,
		Prompts:      prompts,
		Tools:        tools,
		MaxTokens:    chatReq.MaxTokens,
		CacheKey:     chatReq.CacheKey,
		SessionID:    chatReq.SessionID,
		PolicyKey:    chatReq.PolicyKey,
		TurnIndex:    chatReq.TurnIndex,
		JSONOutput:   chatReq.JSONOutput,
		JSONCheck:    chatReq.JSONCheck,
		Compaction:   chatReq.Compaction,
		ToolRoutes:   chatReq.ToolRoutes,
	}
}

func (t *OutboundTransformer) accountKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:8])
}

func (t *OutboundTransformer) TransformRequest(ctx context.Context, llmReq *llm.Request) (*httpclient.Request, error) {
	token := strings.TrimSpace(t.apiKeyProvider.Get(ctx))
	accountKey := t.accountKey(token)

	chatReq, err := buildChatRequest(llmReq, accountKey, t.state)
	if err != nil {
		if errors.Is(err, ErrUnsupportedAttachment) {
			return nil, &llm.ResponseError{
				StatusCode: http.StatusBadGateway,
				Detail: llm.ErrorDetail{
					Message: err.Error(),
					Type:    string(FailureUnavailable),
					Code:    "unsupported_input",
				},
			}
		}
		return nil, err
	}

	body, err := json.Marshal(chatReq)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal Devin chat request: %w", err)
	}
	jsonBody, err := json.Marshal(t.buildLoggedRequest(chatReq))
	if err != nil {
		jsonBody = body
	}

	headers := devinChatHeaders(token, newSentryTrace())

	return &httpclient.Request{
		Method:                  http.MethodPost,
		URL:                     t.chatURL,
		Headers:                 headers,
		ContentType:             "application/connect+proto",
		Body:                    body,
		JSONBody:                jsonBody,
		RequestType:             llm.RequestTypeChat.String(),
		APIFormat:               llm.APIFormatDevinChat.String(),
		StreamDecoder:           newConnectDecoder,
		SkipInboundHeaderFilter: skipAllInboundHeaders,
	}, nil
}

func (t *OutboundTransformer) streamOptionsFromBody(ctx context.Context, body []byte, requestBytes int) (streamOptions, *ChatRequest, error) {
	var chatReq ChatRequest
	if err := json.Unmarshal(body, &chatReq); err != nil {
		return streamOptions{}, nil, fmt.Errorf("invalid Devin chat request body: %w", err)
	}
	routes := make(map[string]ToolRouteKV, len(chatReq.ToolRoutes))
	for _, r := range chatReq.ToolRoutes {
		routes[r.WireName] = r
	}
	token := strings.TrimSpace(t.apiKeyProvider.Get(ctx))
	opts := streamOptions{
		model:        chatReq.Model,
		accountKey:   t.accountKey(token),
		strict:       t.fallbackMode == FallbackModeStrict,
		planBilled:   chatReq.PlanBilled,
		cooldown:     t.fallbackCooldown,
		jsonOutput:   chatReq.JSONOutput,
		jsonCheck:    chatReq.JSONCheck,
		compaction:   chatReq.Compaction,
		routes:       routes,
		requestBytes: requestBytes,
	}
	if t.onFallback != nil {
		opts.onFallback = func(ev FallbackEvent) {
			t.onFallback(ctx, ev)
		}
	}
	if t.onTokenVerified != nil {
		opts.onTokenCheck = func(_ ClassifiedError) {
			(&devinExecutor{transformer: t}).verifyToken(ctx)
		}
	}
	if t.onAccountPause != nil {
		opts.onAccountPause = func(classified ClassifiedError) {
			t.onAccountPause(ctx, classified)
		}
	}
	if t.onReply != nil {
		opts.onReply = func(ev ReplyEvent) {
			t.onReply(ctx, ev)
		}
	}
	return opts, &chatReq, nil
}

func (t *OutboundTransformer) TransformResponse(_ context.Context, httpResp *httpclient.Response) (*llm.Response, error) {
	if httpResp == nil {
		return nil, errors.New("Devin response is nil")
	}
	var resp llm.Response
	if err := json.Unmarshal(httpResp.Body, &resp); err != nil {
		return nil, fmt.Errorf("failed to decode aggregated Devin response: %w", err)
	}
	return &resp, nil
}

func (t *OutboundTransformer) TransformStream(ctx context.Context, req *httpclient.Request, stream streams.Stream[*httpclient.StreamEvent]) (streams.Stream[*llm.Response], error) {
	opts, _, err := t.streamOptionsFromBody(ctx, req.Body, len(req.Body))
	if err != nil {
		return nil, err
	}
	return transformEventStream(opts, stream), nil
}

func (t *OutboundTransformer) AggregateStreamChunks(ctx context.Context, req *httpclient.Request, chunks []*httpclient.StreamEvent) ([]byte, llm.ResponseMeta, error) {
	opts := streamOptions{strict: t.fallbackMode == FallbackModeStrict, cooldown: t.fallbackCooldown}
	if req != nil && len(req.Body) > 0 {
		if parsed, _, err := t.streamOptionsFromBody(ctx, req.Body, len(req.Body)); err == nil {
			opts = parsed
		}
	}
	// Strip all side-effect hooks: AggregateStreamChunks runs during persistence
	// after TransformStream has already executed runtime callbacks.
	opts.onFallback = nil
	opts.onTokenCheck = nil
	opts.onAccountPause = nil
	opts.onReply = nil

	resp, devinMeta, meta, err := aggregateEventsWithMeta(opts, chunks, false)
	if err != nil {
		return nil, llm.ResponseMeta{}, err
	}
	body, err := marshalAggregatedResponse(resp, devinMeta)
	if err != nil {
		return nil, llm.ResponseMeta{}, fmt.Errorf("failed to marshal aggregated Devin response: %w", err)
	}
	return body, meta, nil
}

func (t *OutboundTransformer) TransformError(ctx context.Context, httpErr *httpclient.Error) *llm.ResponseError {
	if httpErr == nil {
		return nil
	}
	classified := ClassifyHTTP(httpErr.StatusCode, httpErr.Body, 0, ParseRetryAfter(httpErr.Headers))
	if classified.TokenSuspect && t.onTokenVerified != nil {
		(&devinExecutor{transformer: t}).verifyToken(ctx)
	} else if classified.Pause != nil && t.onAccountPause != nil {
		t.onAccountPause(ctx, classified)
	}
	return classified.ToResponseError()
}

func (t *OutboundTransformer) CustomizeExecutor(base pipeline.Executor) pipeline.Executor {
	return &devinExecutor{transformer: t, base: base}
}

type devinExecutor struct {
	transformer *OutboundTransformer
	base        pipeline.Executor
}

func (e *devinExecutor) pausedError() *llm.ResponseError {
	return &llm.ResponseError{
		StatusCode: http.StatusServiceUnavailable,
		Detail: llm.ErrorDetail{
			Message: "This upstream account is paused (plan fallback, quota, access or token problem)",
			Type:    string(FailureUnavailable),
			Code:    FallbackErrorCode,
		},
	}
}

// requestTooLargeError is a 413 so the pipeline does not upload the same oversized body again.
func requestTooLargeError(size int) *llm.ResponseError {
	return &llm.ResponseError{
		StatusCode: http.StatusRequestEntityTooLarge,
		Detail: llm.ErrorDetail{
			Message: fmt.Sprintf(
				"The request is %d MiB, over the upstream limit of %d MiB. Compact the conversation or remove some images.",
				size/(1024*1024), maxWireRequestBytes/(1024*1024),
			),
			Type: string(FailureInvalidRequest),
			Code: "request_too_large",
		},
	}
}

func (e *devinExecutor) handleHTTPError(ctx context.Context, httpErr *httpclient.Error, protoLen int) *llm.ResponseError {
	classified := ClassifyHTTP(httpErr.StatusCode, httpErr.Body, protoLen, ParseRetryAfter(httpErr.Headers))
	if classified.TokenSuspect {
		e.verifyTokenAsync(ctx, httpErr)
	} else if classified.Pause != nil && e.transformer.onAccountPause != nil {
		e.transformer.onAccountPause(ctx, classified)
	}
	return classified.ToResponseError()
}

func (e *devinExecutor) prepareWireRequest(ctx context.Context, req *httpclient.Request, chatReq *ChatRequest, moveSystem bool) (*httpclient.Request, int) {
	token := strings.TrimSpace(e.transformer.apiKeyProvider.Get(ctx))
	cloneReq := *chatReq
	cloneReq.Prompts = slices.Clone(chatReq.Prompts)
	if moveSystem {
		cloneReq.MoveSystemIntoUser()
	}
	id := Identity{
		ClientVersion: e.transformer.clientVersion,
		Token:         token,
		OS:            clientOSLinux,
		Fingerprint:   DeviceFingerprint(e.transformer.accountKey(token)),
	}
	protoBytes := EncodeChatRequest(id, &cloneReq)
	framed := encodeConnectFrame(protoBytes)

	wire := *req
	wire.Body = framed
	wire.ContentType = "application/connect+proto"
	// Build a fresh header allowlist matching cpr-devin chat_http_request so no
	// external/client headers (User-Agent, X-Stainless-*, header overrides, etc.)
	// can leak onto the Connect-RPC wire request.
	sentryTrace := ""
	if !moveSystem && req.Headers != nil {
		sentryTrace = req.Headers.Get("Sentry-Trace")
	}
	if sentryTrace == "" {
		sentryTrace = newSentryTrace()
	}
	wire.Headers = devinChatHeaders(token, sentryTrace)
	// Explicit empty User-Agent tells Go net/http (and httpclient.BuildHttpRequest)
	// to omit the User-Agent header completely, matching cpr-devin/reqwest.
	wire.Headers["User-Agent"] = []string{""}
	wire.StreamDecoder = newConnectDecoder
	return &wire, len(protoBytes)
}

func (e *devinExecutor) DoStream(ctx context.Context, req *httpclient.Request) (streams.Stream[*httpclient.StreamEvent], error) {
	if e.transformer.isPaused != nil && e.transformer.isPaused() {
		return nil, e.pausedError()
	}
	opts, chatReq, err := e.transformer.streamOptionsFromBody(ctx, req.Body, 0)
	if err != nil {
		return nil, err
	}

	alreadyMoved := e.transformer.state.SystemInUser(chatReq.PolicyKey)
	wireReq, protoLen := e.prepareWireRequest(ctx, req, chatReq, alreadyMoved)
	opts.requestBytes = protoLen
	if protoLen > maxWireRequestBytes {
		return nil, requestTooLargeError(protoLen)
	}

	stream, err := e.base.DoStream(ctx, wireReq)
	if err != nil {
		var httpErr *httpclient.Error
		if errors.As(err, &httpErr) {
			return nil, e.handleHTTPError(ctx, httpErr, protoLen)
		}
		return nil, err
	}
	if alreadyMoved || chatReq.SystemPrompt == "" {
		return stream, nil
	}
	return &devinContentPolicyRetryStream{
		ctx:       ctx,
		executor:  e,
		origReq:   req,
		chatReq:   chatReq,
		policyKey: chatReq.PolicyKey,
		inner:     stream,
	}, nil
}

// devinContentPolicyRetryStream transparently retries a streaming GetChatMessage once
// with system_prompt moved into the first user message when Devin rejects the system prompt
// with permission_denied + "content policy" before any output has been produced.
type devinContentPolicyRetryStream struct {
	ctx           context.Context
	executor      *devinExecutor
	origReq       *httpclient.Request
	chatReq       *ChatRequest
	policyKey     string
	inner         streams.Stream[*httpclient.StreamEvent]
	current       *httpclient.StreamEvent
	err           error
	retried       bool
	hasOutput     bool
	markOnSuccess bool
	closed        bool
}

func (s *devinContentPolicyRetryStream) Next() bool {
	if s.err != nil || s.closed {
		return false
	}
	for {
		if !s.inner.Next() {
			s.err = s.inner.Err()
			return false
		}
		ev := s.inner.Current()
		if ev != nil && ev.Type == eventTypeFrame {
			var frame ChatFrame
			if json.Unmarshal(ev.Data, &frame) == nil {
				if len(frame.Text) > 0 || len(frame.Thinking) > 0 || len(frame.Signature) > 0 || len(frame.ToolCalls) > 0 {
					s.hasOutput = true
				}
			}
		}
		if ev != nil && ev.Type == eventTypeEndStream {
			var endErr endStreamError
			if json.Unmarshal(ev.Data, &endErr) == nil && endErr.Code != "" {
				if !s.retried && !s.hasOutput && endErr.Code == "permission_denied" &&
					strings.Contains(strings.ToLower(endErr.Message), "content policy") {
					s.retried = true
					_ = s.inner.Close()
					wireReq2, protoLen2 := s.executor.prepareWireRequest(s.ctx, s.origReq, s.chatReq, true)
					stream2, err2 := s.executor.base.DoStream(s.ctx, wireReq2)
					if err2 != nil {
						var httpErr *httpclient.Error
						if errors.As(err2, &httpErr) {
							s.err = s.executor.handleHTTPError(s.ctx, httpErr, protoLen2)
							return false
						}
						s.err = err2
						return false
					}
					s.inner = stream2
					s.markOnSuccess = true
					continue
				}
			} else if s.markOnSuccess {
				s.executor.transformer.state.MarkSystemInUser(s.policyKey)
				s.markOnSuccess = false
			}
		}
		s.current = ev
		return true
	}
}

func (s *devinContentPolicyRetryStream) Current() *httpclient.StreamEvent { return s.current }
func (s *devinContentPolicyRetryStream) Err() error                       { return s.err }
func (s *devinContentPolicyRetryStream) Close() error {
	s.closed = true
	if s.inner != nil {
		return s.inner.Close()
	}
	return nil
}

func (e *devinExecutor) Do(ctx context.Context, req *httpclient.Request) (*httpclient.Response, error) {
	if e.transformer.isPaused != nil && e.transformer.isPaused() {
		return nil, e.pausedError()
	}
	opts, chatReq, err := e.transformer.streamOptionsFromBody(ctx, req.Body, 0)
	if err != nil {
		return nil, err
	}

	runOnce := func(moveSystem bool) ([]*httpclient.StreamEvent, http.Header, int, error) {
		wireReq, protoLen := e.prepareWireRequest(ctx, req, chatReq, moveSystem)
		if protoLen > maxWireRequestBytes {
			return nil, nil, protoLen, requestTooLargeError(protoLen)
		}
		stream, err := e.base.DoStream(ctx, wireReq)
		if err != nil {
			var httpErr *httpclient.Error
			if errors.As(err, &httpErr) {
				return nil, nil, protoLen, e.handleHTTPError(ctx, httpErr, protoLen)
			}
			return nil, nil, protoLen, err
		}
		defer func() { _ = stream.Close() }()

		var events []*httpclient.StreamEvent
		for stream.Next() {
			events = append(events, stream.Current())
		}
		if err := stream.Err(); err != nil {
			return nil, nil, protoLen, err
		}
		return events, httpclient.GetResponseHeaders(stream), protoLen, nil
	}

	alreadyMoved := e.transformer.state.SystemInUser(chatReq.PolicyKey)
	events, upstreamHeaders, protoLen, err := runOnce(alreadyMoved)
	if err != nil {
		return nil, err
	}

	opts.requestBytes = protoLen
	resp, devinMeta, _, aggErr := aggregateEventsWithMeta(opts, events, true)
	if aggErr != nil {
		// One-shot content policy retry with system_prompt moved into the first user turn.
		var respErr *llm.ResponseError
		if !alreadyMoved && errors.As(aggErr, &respErr) && respErr.Detail.Code == "permission_denied" &&
			strings.Contains(strings.ToLower(respErr.Detail.Message), "content policy") {
			events2, headers2, protoLen2, err2 := runOnce(true)
			if err2 != nil {
				return nil, err2
			}
			opts.requestBytes = protoLen2
			resp2, devinMeta2, _, aggErr2 := aggregateEventsWithMeta(opts, events2, true)
			if aggErr2 == nil {
				e.transformer.state.MarkSystemInUser(chatReq.PolicyKey)
				resp = resp2
				devinMeta = devinMeta2
				upstreamHeaders = headers2
				aggErr = nil
			} else {
				aggErr = aggErr2
			}
		}
	}
	if aggErr != nil {
		var fbErr *FallbackError
		if errors.As(aggErr, &fbErr) {
			return nil, fbErr.ToResponseError()
		}
		var tsErr *tokenSuspectError
		if errors.As(aggErr, &tsErr) {
			e.verifyToken(ctx)
			return nil, tsErr.classified.ToResponseError()
		}
		return nil, aggErr
	}

	body, err := marshalAggregatedResponse(resp, devinMeta)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal Devin aggregated response: %w", err)
	}
	return &httpclient.Response{
		StatusCode: http.StatusOK,
		Headers: httpclient.MergeForwardResponseHeaders(http.Header{
			"Content-Type": []string{"application/json"},
		}, upstreamHeaders),
		Body:    body,
		Request: req,
	}, nil
}

func (e *devinExecutor) verifyToken(ctx context.Context) {
	if e.transformer.onTokenVerified == nil {
		return
	}
	token := strings.TrimSpace(e.transformer.apiKeyProvider.Get(ctx))
	status, statusCode, body, err := FetchUserStatusWithClient(ctx, e.transformer.httpClient, e.transformer.baseURL, token, e.transformer.clientVersion, e.transformer.accountKey(token))
	if statusCode == http.StatusUnauthorized {
		e.transformer.onTokenVerified(ctx, TokenCheckInvalid, err)
		return
	}
	if code, _, ok := parseConnectJSONError(body); ok && code == "unauthenticated" {
		e.transformer.onTokenVerified(ctx, TokenCheckInvalid, errors.New("unauthenticated"))
		return
	}
	if err == nil && statusCode == http.StatusOK {
		if status.Plan == "" {
			e.transformer.onTokenVerified(ctx, TokenCheckUnknown, errors.New("GetUserStatus returned HTTP 200 without plan"))
			return
		}
		if e.transformer.onUserStatus != nil {
			e.transformer.onUserStatus(ctx, status)
		}
		e.transformer.onTokenVerified(ctx, TokenCheckValid, nil)
		return
	}
	e.transformer.onTokenVerified(ctx, TokenCheckUnknown, err)
}

func (e *devinExecutor) verifyTokenAsync(ctx context.Context, _ *httpclient.Error) {
	e.verifyToken(ctx)
}

// FetchUserStatusWithClient calls Devin's unary GetUserStatus endpoint using AxonHub's
// httpclient.HttpClient (preserving channel proxy and redirect policies) when provided.
func FetchUserStatusWithClient(ctx context.Context, hc *httpclient.HttpClient, baseURL, token, clientVersion, accountKey string) (UserStatus, int, []byte, error) {
	baseURL = strings.TrimSuffix(strings.TrimSpace(baseURL), "##")
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	if hc == nil {
		return fetchUserStatusStdlib(ctx, nil, baseURL, token, clientVersion, accountKey)
	}
	if clientVersion == "" {
		clientVersion = DefaultClientVersion
	}
	if accountKey == "" {
		sum := sha256.Sum256([]byte(token))
		accountKey = hex.EncodeToString(sum[:8])
	}
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	reqBytes := EncodeUserStatusRequest(Identity{
		ClientVersion: clientVersion,
		Token:         token,
		OS:            clientOSLinux,
		Fingerprint:   DeviceFingerprint(accountKey),
	})
	url := strings.TrimRight(baseURL, "/") + UserStatusPath
	req := httpclient.NewRequestBuilder().
		WithMethod(http.MethodPost).
		WithURL(url).
		WithHeader("Authorization", "Basic "+token+"-"+token).
		WithHeader("Content-Type", "application/proto").
		WithHeader("Connect-Protocol-Version", "1").
		WithHeader("Accept", "*/*").
		WithHeader("User-Agent", "").
		WithBody(bytes.Clone(reqBytes)).
		Build()

	resp, err := hc.WithRejectRedirects().Do(reqCtx, req)
	if err != nil {
		if httpErr, ok := errors.AsType[*httpclient.Error](err); ok {
			return UserStatus{}, httpErr.StatusCode, httpErr.Body, httpErr
		}
		return UserStatus{}, 0, nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return UserStatus{}, resp.StatusCode, resp.Body, fmt.Errorf("GetUserStatus returned HTTP %d", resp.StatusCode)
	}
	return ParseUserStatus(resp.Body), resp.StatusCode, resp.Body, nil
}

// FetchUserStatus calls Devin's unary GetUserStatus endpoint (application/proto, no Connect envelope).
func FetchUserStatus(ctx context.Context, httpClient *http.Client, baseURL, token, clientVersion, accountKey string) (UserStatus, int, error) {
	st, code, _, err := fetchUserStatusStdlib(ctx, httpClient, baseURL, token, clientVersion, accountKey)
	if err != nil {
		return st, code, err
	}
	if st.Plan == "" {
		return st, code, errors.New("GetUserStatus returned HTTP 200 without a plan")
	}
	return st, code, nil
}

func fetchUserStatusStdlib(ctx context.Context, httpClient *http.Client, baseURL, token, clientVersion, accountKey string) (UserStatus, int, []byte, error) {
	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: 20 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	baseURL = strings.TrimSuffix(strings.TrimSpace(baseURL), "##")
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	if clientVersion == "" {
		clientVersion = DefaultClientVersion
	}
	if accountKey == "" {
		sum := sha256.Sum256([]byte(token))
		accountKey = hex.EncodeToString(sum[:8])
	}
	reqBytes := EncodeUserStatusRequest(Identity{
		ClientVersion: clientVersion,
		Token:         token,
		OS:            clientOSLinux,
		Fingerprint:   DeviceFingerprint(accountKey),
	})
	url := strings.TrimRight(baseURL, "/") + UserStatusPath
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(reqBytes))
	if err != nil {
		return UserStatus{}, 0, nil, err
	}
	httpReq.Header.Set("Authorization", "Basic "+token+"-"+token)
	httpReq.Header.Set("Content-Type", "application/proto")
	httpReq.Header.Set("Connect-Protocol-Version", "1")
	httpReq.Header.Set("Accept", "*/*")
	httpReq.Header["User-Agent"] = []string{""}

	resp, err := httpClient.Do(httpReq)
	if err != nil {
		return UserStatus{}, 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	data, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return UserStatus{}, resp.StatusCode, nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return UserStatus{}, resp.StatusCode, data, fmt.Errorf("GetUserStatus returned HTTP %d", resp.StatusCode)
	}
	return ParseUserStatus(data), resp.StatusCode, data, nil
}
