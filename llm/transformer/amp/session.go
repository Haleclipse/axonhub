// 职责: 实现 Amp RivetKit threadActor Raw WebSocket JSON-RPC 2.0 会话客户端（连接、心跳、bootstrap、同步 tool_lease ack、流式事件读取）。
// 关联文件:
//   llm/transformer/amp/constants.go
//   llm/transformer/amp/auth.go
//   llm/transformer/amp/client.go
//   llm/transformer/amp/pool.go
//   llm/transformer/amp/outbound.go
//   llm/transformer/amp/turn_tools.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   RivetKit 协议要求 Sec-WebSocket-Protocol 携带 rivet_conn_params.<encodeURIComponent(json)>，
//   连接建立后每 5 秒发送文本帧 "ping" 维持心跳，并在 5 分钟 wsToken 过期前周期性调用 client_reauthorize 续期。
//   收到 tool_lease 事件时必须在读循环中同步发送 executor_tool_lease_ack，避免与随后的 executor_tool_result 竞态。
//   所有自建 goroutine 必须带顶层 defer recover() 防护。

package amp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
)

const base62Alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

var (
	// Amp wsToken TTL is 300s (EKe = 300 in Amp CLI). Reauthorize proactively before expiry
	// (matching Amp CLI vft: 300s - 30s - rand(0..15s) = 255s..270s).
	wsReauthBaseIntervalNs atomic.Int64
	wsReauthJitterNs       atomic.Int64
	wsReauthRetryDelayNs   atomic.Int64

	// Mid-turn reconnect backoff parameters (mirrors Amp CLI scheduleReconnect: 1.5x exponential + 0.8..1.2 jitter, max 5 attempts).
	wsReconnectMaxAttempts atomic.Int32
	wsReconnectBaseDelayNs atomic.Int64
	wsReconnectMaxDelayNs  atomic.Int64
)

func init() {
	wsReauthBaseIntervalNs.Store(int64(255 * time.Second))
	wsReauthJitterNs.Store(int64(15 * time.Second))
	wsReauthRetryDelayNs.Store(int64(15 * time.Second))

	wsReconnectMaxAttempts.Store(5)
	wsReconnectBaseDelayNs.Store(int64(400 * time.Millisecond))
	wsReconnectMaxDelayNs.Store(int64(5 * time.Second))
}

func nextWSReconnectDelay(attempt int) time.Duration {
	base := float64(wsReconnectBaseDelayNs.Load())
	if base <= 0 {
		return 0
	}
	maxDelay := float64(wsReconnectMaxDelayNs.Load())
	if maxDelay <= 0 {
		maxDelay = base
	}
	if attempt < 1 {
		attempt = 1
	}
	delay := math.Min(base*math.Pow(1.5, float64(attempt-1)), maxDelay)
	// Apply 0.8..1.2 jitter matching Amp CLI getReconnectDelayMs.
	jitterFactor := 1.0
	if n, err := rand.Int(rand.Reader, big.NewInt(401)); err == nil {
		jitterFactor = 0.8 + float64(n.Int64())/1000.0
	}
	return time.Duration(delay * jitterFactor)
}

// NewMessageID generates an Amp protocol message ID matching ^M-[0-9A-Za-z]{22}$.
func NewMessageID() string {
	return newPrefixedBase62("M-")
}

// NewToolUseID generates an Amp protocol tool use ID matching ^TU-[0-9A-Za-z]{22}$.
func NewToolUseID() string {
	return newPrefixedBase62("TU-")
}

func newPrefixedBase62(prefix string) string {
	b := make([]byte, 22)
	max := big.NewInt(int64(len(base62Alphabet)))
	for i := range b {
		n, err := rand.Int(rand.Reader, max)
		if err != nil {
			b[i] = base62Alphabet[int(time.Now().UnixNano()+int64(i))%len(base62Alphabet)]
			continue
		}
		b[i] = base62Alphabet[n.Int64()]
	}
	return prefix + string(b)
}

// ToolDefinition matches Amp's Hle tool registration schema.
type ToolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
	Source      any            `json:"source,omitempty"`
	Meta        map[string]any `json:"meta,omitempty"`
}

// ServerEvent is a normalized server notification from threadActor.
type ServerEvent struct {
	Type string
	Raw  json.RawMessage
}

// Usage mirrors Amp's BVe usage object inside delta and message_added events.
type Usage struct {
	Model                    string `json:"model,omitempty"`
	ReasoningEffort          string `json:"reasoningEffort,omitempty"`
	MaxInputTokens           int64  `json:"maxInputTokens,omitempty"`
	InputTokens              int64  `json:"inputTokens,omitempty"`
	OutputTokens             int64  `json:"outputTokens,omitempty"`
	CacheCreationInputTokens *int64 `json:"cacheCreationInputTokens,omitempty"`
	CacheReadInputTokens     *int64 `json:"cacheReadInputTokens,omitempty"`
	TotalInputTokens         int64  `json:"totalInputTokens,omitempty"`
	ThinkingBudget           int64  `json:"thinkingBudget,omitempty"`
	ReasoningOutputTokens    int64  `json:"reasoningOutputTokens,omitempty"`
	Estimated                bool   `json:"estimated,omitempty"`
}

// ContentBlock represents one block inside an Amp delta or assistant message.
type ContentBlock struct {
	Type             string          `json:"type"`
	BlockState       string          `json:"blockState,omitempty"`
	Text             string          `json:"text,omitempty"`
	Hidden           bool            `json:"hidden,omitempty"`
	Thinking         string          `json:"thinking,omitempty"`
	Signature        string          `json:"signature,omitempty"`
	Data             string          `json:"data,omitempty"` // redacted_thinking
	ID               string          `json:"id,omitempty"`   // tool_use
	Name             string          `json:"name,omitempty"` // tool_use
	Complete         *bool           `json:"complete,omitempty"`
	Input            json.RawMessage `json:"input,omitempty"`
	InputPartialJSON *struct {
		JSON string `json:"json"`
	} `json:"inputPartialJSON,omitempty"`
	InputPartialJSONDelta *struct {
		JSON string `json:"json"`
	} `json:"inputPartialJSONDelta,omitempty"`
	Metadata json.RawMessage `json:"metadata,omitempty"`
}

// DeltaEvent models Amp's real streaming "delta" notification.
type DeltaEvent struct {
	Type             string         `json:"type"`
	MessageID        string         `json:"messageId"`
	Role             string         `json:"role"`
	Blocks           []ContentBlock `json:"blocks,omitempty"`
	BlockIndex       int            `json:"blockIndex"`
	ContentMode      string         `json:"contentMode,omitempty"` // "append" (default) | "snapshot"
	State            string         `json:"state"`                 // start|generating|tool_use|complete|error|aborted
	Usage            *Usage         `json:"usage,omitempty"`
	ParentToolCallID string         `json:"parentToolCallId,omitempty"`
}

// ProtocolMessage models an Amp message inside message_added / message_updated events.
type ProtocolMessage struct {
	ThreadID        string         `json:"threadId,omitempty"`
	Role            string         `json:"role"`
	Content         []ContentBlock `json:"content"`
	MessageID       string         `json:"messageId"`
	Usage           *Usage         `json:"usage,omitempty"`
	ParentToolUseID string         `json:"parentToolUseId,omitempty"`
	State           *struct {
		Type       string `json:"type"`
		StopReason string `json:"stopReason,omitempty"`
	} `json:"state,omitempty"`
}

// MessageEvent models Amp's message_added / message_updated notifications.
type MessageEvent struct {
	Type            string          `json:"type"`
	Message         ProtocolMessage `json:"message"`
	Seq             int             `json:"seq"`
	ParentToolUseID string          `json:"parentToolUseId,omitempty"`
}

// ToolLeaseEvent models Amp's tool_lease notification requesting local execution of a tool.
type ToolLeaseEvent struct {
	Type             string          `json:"type"`
	ToolCallID       string          `json:"toolCallId"`
	ToolName         string          `json:"toolName"`
	Args             json.RawMessage `json:"args,omitempty"`
	MessageID        string          `json:"messageId"`
	ParentToolCallID string          `json:"parentToolCallId,omitempty"`
}

// AgentStateEvent models Amp's real "agent_state" notification.
type AgentStateEvent struct {
	Type      string `json:"type"`
	State     string `json:"state"`
	MessageID string `json:"messageId,omitempty"`
	AgentMode string `json:"agentMode,omitempty"`
}

// ErrorSetEvent models Amp's real "error_set" notification (OAr / AAr schema).
type ErrorSetEvent struct {
	Type  string `json:"type"`
	Seq   int    `json:"seq"`
	Error struct {
		Message          string                 `json:"message"`
		Code             string                 `json:"code,omitempty"`
		Source           string                 `json:"source,omitempty"`
		RetryAt          json.RawMessage        `json:"retryAt,omitempty"`
		Attempt          int                    `json:"attempt,omitempty"`
		Details          *ErrorDetails          `json:"details,omitempty"`
		ModelProvider    *ErrorModelProvider    `json:"modelProvider,omitempty"`
		UpstreamProvider *ErrorUpstreamProvider `json:"upstreamProvider,omitempty"`
	} `json:"error"`
}

// SimpleErrorEvent models Amp's error notification.
type SimpleErrorEvent struct {
	Type    string `json:"type"`
	Message string `json:"message"`
	Code    string `json:"code,omitempty"`
}

// ExecutorConnectedEvent models Amp's executor_connected notification.
type ExecutorConnectedEvent struct {
	Type                string `json:"type"`
	ExecutorID          string `json:"executorId"`
	RegisteredToolCount int    `json:"registeredToolCount"`
	ArchiveAfterTurn    bool   `json:"archiveAfterTurn"`
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      string          `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// ThreadSession represents an active RivetKit Raw WebSocket session bound to one Amp threadActor.
type ThreadSession struct {
	client *Client
	creds  *ThreadActorCredentials
	conn   *websocket.Conn

	ctx    context.Context
	cancel context.CancelFunc

	writeMu sync.Mutex
	reqSeq  atomic.Int64

	pendingMu sync.Mutex
	pending   map[string]chan rpcResponse

	eventsCh  chan ServerEvent
	closedCh  chan struct{}
	closeOnce sync.Once
	closeErrMu sync.Mutex
	closeErr   error

	resumeVersion            atomic.Int64
	actorStopping            atomic.Bool
	supportsArchiveAfterTurn atomic.Bool
}

// DialThreadSession connects to the RivetKit Raw WebSocket for creds.ThreadID.
func DialThreadSession(ctx context.Context, client *Client, creds *ThreadActorCredentials) (*ThreadSession, error) {
	wsURL := buildRivetWSURL(client.Tokens.BaseURL(), creds.ThreadID)

	connParams := map[string]any{
		"wsToken": creds.WSToken,
		"clientApplication": map[string]any{
			"type":    "cli",
			"name":    "CLI Execute Mode",
			"version": client.Tokens.ClientVersion(),
		},
		"interactiveClient":     false,
		"supportsStoppingActor": false,
		"transport":             "json-rpc",
	}
	paramsJSON, err := json.Marshal(connParams)
	if err != nil {
		return nil, err
	}

	subprotocols := []string{
		"rivet",
		"rivet_encoding.bare",
		"rivet_skip_ready_wait",
		"rivet_conn_params." + encodeURIComponent(string(paramsJSON)),
	}

	hdr := make(http.Header)
	client.Tokens.ApplyAmpHeaders(hdr)
	hdr.Set("User-Agent", client.Tokens.UserAgent())

	conn, resp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPClient:   client.HTTPClient,
		HTTPHeader:   hdr,
		Subprotocols: subprotocols,
	})
	if err != nil {
		statusInfo := ""
		if resp != nil {
			statusInfo = fmt.Sprintf(" (HTTP %d)", resp.StatusCode)
		}
		return nil, fmt.Errorf("dial amp threadActor ws%s: %w", statusInfo, err)
	}
	conn.SetReadLimit(32 << 20) // 32 MiB

	sctx, scancel := context.WithCancel(context.Background())
	s := &ThreadSession{
		client:   client,
		creds:    creds,
		conn:     conn,
		ctx:      sctx,
		cancel:   scancel,
		pending:  make(map[string]chan rpcResponse),
		eventsCh: make(chan ServerEvent, 512),
		closedCh: make(chan struct{}),
	}

	go s.readLoop()
	go s.pingLoop()
	go s.reauthLoop()
	return s, nil
}

func (s *ThreadSession) ThreadID() string               { return s.creds.ThreadID }
func (s *ThreadSession) Creds() *ThreadActorCredentials { return s.creds }
func (s *ThreadSession) Events() <-chan ServerEvent     { return s.eventsCh }
func (s *ThreadSession) Done() <-chan struct{}          { return s.closedCh }

func (s *ThreadSession) ResumeVersion() int {
	if s == nil {
		return 0
	}
	return int(s.resumeVersion.Load())
}

func (s *ThreadSession) SetResumeVersion(v int) {
	if s == nil || v < 0 {
		return
	}
	s.resumeVersion.Store(int64(v))
}

// AdvanceResumeSeq advances the session resume cursor monotonically (mirrors Amp CLI mEe.advanceFromSeq).
func (s *ThreadSession) AdvanceResumeSeq(seq int) {
	if s == nil || seq < 1 {
		return
	}
	target := int64(seq)
	for {
		cur := s.resumeVersion.Load()
		if target <= cur {
			return
		}
		if s.resumeVersion.CompareAndSwap(cur, target) {
			return
		}
	}
}

func (s *ThreadSession) ActorStopping() bool {
	if s == nil {
		return false
	}
	return s.actorStopping.Load()
}

func (s *ThreadSession) setCloseErr(err error) {
	if s == nil || err == nil {
		return
	}
	s.closeErrMu.Lock()
	if s.closeErr == nil {
		s.closeErr = err
	}
	s.closeErrMu.Unlock()
}

func (s *ThreadSession) CloseErr() error {
	if s == nil {
		return nil
	}
	s.closeErrMu.Lock()
	defer s.closeErrMu.Unlock()
	return s.closeErr
}

func (s *ThreadSession) Close() error {
	if s == nil {
		return nil
	}
	var err error
	s.closeOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		if s.conn != nil {
			err = s.conn.Close(websocket.StatusNormalClosure, "client disconnect")
		}
		if s.closedCh != nil {
			close(s.closedCh)
		}
	})
	return err
}

func (s *ThreadSession) pingLoop() {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("amp thread session pingLoop panic", "thread_id", s.creds.ThreadID, "panic", r)
			_ = s.Close()
		}
	}()

	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
			s.writeMu.Lock()
			wctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
			err := s.conn.Write(wctx, websocket.MessageText, []byte("ping"))
			cancel()
			s.writeMu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

func nextWSReauthDelay() time.Duration {
	base := time.Duration(wsReauthBaseIntervalNs.Load())
	if base <= 0 {
		return 0
	}
	jitter := time.Duration(wsReauthJitterNs.Load())
	if jitter <= 0 {
		return base
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(jitter)))
	if err != nil {
		return base
	}
	return base + time.Duration(n.Int64())
}

// reauthLoop proactively renews the 5-minute wsToken via POST /api/thread-actors + client_reauthorize
// so long-running pooled sessions and multi-minute local tool executions never get dropped at 300s.
func (s *ThreadSession) reauthLoop() {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("amp thread session reauthLoop panic", "thread_id", s.creds.ThreadID, "panic", r)
		}
	}()

	if s.client == nil || s.creds == nil || s.creds.ThreadID == "" {
		return
	}
	delay := nextWSReauthDelay()
	if delay <= 0 {
		return
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	consecutiveFailures := 0
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-timer.C:
			rctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
			creds, err := s.client.AttachThreadActor(rctx, s.creds.ThreadID, nil)
			if err == nil {
				err = s.Reauthorize(rctx, creds.WSToken)
			}
			cancel()

			if err != nil {
				if s.ctx.Err() != nil {
					return
				}
				consecutiveFailures++
				slog.Warn("amp thread session client_reauthorize failed",
					"thread_id", s.creds.ThreadID,
					"attempt", consecutiveFailures,
					"error", err,
				)
				retryDelay := time.Duration(wsReauthRetryDelayNs.Load())
				if consecutiveFailures <= 2 && retryDelay > 0 {
					timer.Reset(retryDelay)
					continue
				}
				consecutiveFailures = 0
			} else {
				consecutiveFailures = 0
			}
			timer.Reset(nextWSReauthDelay())
		}
	}
}

func (s *ThreadSession) readLoop() {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("amp thread session readLoop panic", "thread_id", s.creds.ThreadID, "panic", r)
		}
		s.closeOnce.Do(func() {
			s.cancel()
			close(s.closedCh)
		})
		s.pendingMu.Lock()
		for id, ch := range s.pending {
			close(ch)
			delete(s.pending, id)
		}
		s.pendingMu.Unlock()
		close(s.eventsCh)
	}()

	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			s.setCloseErr(err)
			return
		}
		text := strings.TrimSpace(string(data))
		if text == "" || text == "pong" {
			continue
		}
		if text == "ping" {
			s.writeMu.Lock()
			wctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
			_ = s.conn.Write(wctx, websocket.MessageText, []byte("pong"))
			cancel()
			s.writeMu.Unlock()
			continue
		}

		var envelope struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      string          `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
			Result  json.RawMessage `json:"result"`
			Error   *rpcError       `json:"error"`
			Type    string          `json:"type"`
		}
		if err := json.Unmarshal(data, &envelope); err == nil {
			// 1. JSON-RPC 2.0 response to a pending request.
			if envelope.ID != "" && envelope.Method == "" {
				s.pendingMu.Lock()
				ch, ok := s.pending[envelope.ID]
				if ok {
					delete(s.pending, envelope.ID)
				}
				s.pendingMu.Unlock()
				if ok {
					ch <- rpcResponse{
						JSONRPC: envelope.JSONRPC,
						ID:      envelope.ID,
						Result:  envelope.Result,
						Error:   envelope.Error,
					}
					close(ch)
				}
				continue
			}

			// 2. JSON-RPC 2.0 server notification.
			if envelope.Method != "" {
				s.handleServerNotification(envelope.Method, envelope.Params)
				continue
			}

			// 3. Direct event object ({type: ...}).
			if envelope.Type != "" {
				s.emitEvent(ServerEvent{Type: envelope.Type, Raw: append([]byte(nil), data...)})
				continue
			}
		}

		// 4. Array batch of events / JSON-RPC notifications.
		var arr []json.RawMessage
		if err := json.Unmarshal(data, &arr); err == nil {
			for _, item := range arr {
				var p struct {
					JSONRPC string          `json:"jsonrpc"`
					Method  string          `json:"method"`
					Params  json.RawMessage `json:"params"`
					Type    string          `json:"type"`
				}
				if json.Unmarshal(item, &p) != nil {
					continue
				}
				if p.Method != "" {
					s.handleServerNotification(p.Method, p.Params)
				} else if p.Type != "" {
					s.emitEvent(ServerEvent{Type: p.Type, Raw: append([]byte(nil), item...)})
				}
			}
		}
	}
}

func (s *ThreadSession) handleServerNotification(method string, params json.RawMessage) {
	if method == "event" && len(params) > 0 {
		var inner struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(params, &inner) == nil && inner.Type != "" {
			s.emitEvent(ServerEvent{Type: inner.Type, Raw: append([]byte(nil), params...)})
			return
		}
	}
	m := map[string]any{}
	if len(params) > 0 {
		_ = json.Unmarshal(params, &m)
	}
	m["type"] = method
	b, _ := json.Marshal(m)
	s.emitEvent(ServerEvent{Type: method, Raw: b})
}

func (s *ThreadSession) emitEvent(ev ServerEvent) {
	if ev.Type == "executor_connected" {
		var ec ExecutorConnectedEvent
		if json.Unmarshal(ev.Raw, &ec) == nil {
			s.supportsArchiveAfterTurn.Store(ec.ArchiveAfterTurn)
		}
	}
	select {
	case s.eventsCh <- ev:
	case <-s.ctx.Done():
	}
}

// Request sends a JSON-RPC 2.0 request and awaits its response.
func (s *ThreadSession) Request(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := fmt.Sprintf("thread-client-%d-%d", time.Now().UnixMilli(), s.reqSeq.Add(1))
	frame := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	raw, err := json.Marshal(frame)
	if err != nil {
		return nil, err
	}

	ch := make(chan rpcResponse, 1)
	s.pendingMu.Lock()
	s.pending[id] = ch
	s.pendingMu.Unlock()

	s.writeMu.Lock()
	err = s.conn.Write(ctx, websocket.MessageText, raw)
	s.writeMu.Unlock()
	if err != nil {
		s.pendingMu.Lock()
		delete(s.pending, id)
		s.pendingMu.Unlock()
		return nil, fmt.Errorf("ws write %s: %w", method, err)
	}

	select {
	case <-ctx.Done():
		s.pendingMu.Lock()
		delete(s.pending, id)
		s.pendingMu.Unlock()
		return nil, ctx.Err()
	case <-s.closedCh:
		if cerr := s.CloseErr(); cerr != nil {
			return nil, fmt.Errorf("ws closed while awaiting %s: %w", method, cerr)
		}
		return nil, fmt.Errorf("ws closed while awaiting %s", method)
	case resp, ok := <-ch:
		if !ok {
			if cerr := s.CloseErr(); cerr != nil {
				return nil, fmt.Errorf("ws closed before response to %s: %w", method, cerr)
			}
			return nil, fmt.Errorf("ws closed before response to %s", method)
		}
		if resp.Error != nil {
			rpcErr := &RPCError{
				Method:  method,
				Code:    resp.Error.Code,
				Message: resp.Error.Message,
				Data:    resp.Error.Data,
			}
			if rpcErr.IsActorStopping() {
				s.actorStopping.Store(true)
			}
			return nil, rpcErr
		}
		return resp.Result, nil
	}
}

// BootstrapOptions configures executor_bootstrap environment and registered tools.
type BootstrapOptions struct {
	ThreadAgent    *ThreadAgent
	Tools          []ToolDefinition
	Workspace      string
	ProjectDisplay string
	Hostname       string
	Username       string
	OS             string
}

// ResolveBootstrapEnv resolves the effective workspace path, project display name, and hostname.
func ResolveBootstrapEnv(hostname, workspaceBase string, now time.Time) (resolvedHost, workspacePath, projectDisplay string) {
	today := now.Format("2006-01-02")
	resolvedHost = strings.TrimSpace(hostname)
	if resolvedHost == "" {
		resolvedHost = DefaultHostname
	}
	base := strings.TrimRight(strings.TrimSpace(workspaceBase), "/")
	if base == "" {
		base = DefaultWorkspaceBase
	}
	if strings.Contains(base, "{date}") {
		workspacePath = strings.ReplaceAll(base, "{date}", today)
	} else {
		workspacePath = base + "/" + today
	}
	projectDisplay = path.Base(workspacePath)
	if projectDisplay == "" || projectDisplay == "/" || projectDisplay == "." {
		projectDisplay = today
	}
	return resolvedHost, workspacePath, projectDisplay
}

// ExecutorBootstrap performs single-frame executor_bootstrap handshake with threadActor.
func (s *ThreadSession) ExecutorBootstrap(ctx context.Context, opts BootstrapOptions) error {
	hostname, ws, projectDisplay := ResolveBootstrapEnv(opts.Hostname, "", time.Now())
	if strings.TrimSpace(opts.Workspace) != "" {
		ws = strings.TrimSpace(opts.Workspace)
		projectDisplay = path.Base(ws)
	}
	if strings.TrimSpace(opts.ProjectDisplay) != "" {
		projectDisplay = strings.TrimSpace(opts.ProjectDisplay)
	}
	username := strings.TrimSpace(opts.Username)
	if username == "" {
		username = DefaultUsername
	}
	osName := strings.TrimSpace(opts.OS)
	if osName != "darwin" && osName != "windows" && osName != "linux" {
		osName = DefaultOS
	}
	tools := opts.Tools
	if tools == nil {
		tools = []ToolDefinition{}
	}

	connect := map[string]any{
		"clientId": "amp-x-" + uuid.NewString(),
		"capabilities": map[string]any{
			"workspaceId":      ws,
			"workingDirectory": ws,
			"pid":              os.Getpid(),
			"environment": map[string]any{
				"os": osName,
			},
			"tags": []string{},
		},
		"executorType": "local-client",
		"ampVersion":   s.client.Tokens.ClientVersion(),
	}
	if opts.ThreadAgent != nil {
		connect["threadAgent"] = opts.ThreadAgent
		if opts.ThreadAgent.Definition != nil {
			connect["agent"] = opts.ThreadAgent.Definition
			connect["agentSelection"] = map[string]any{
				"type":  "custom-agent",
				"agent": opts.ThreadAgent.Definition,
			}
		}
	}

	wsURI := "file://" + ws
	platform := map[string]any{
		"client":          "CLI",
		"clientType":      "cli",
		"clientVersion":   s.client.Tokens.ClientVersion(),
		"os":              osName,
		"osVersion":       DefaultOSVersion,
		"cpuArchitecture": DefaultCPUArch,
		"webBrowser":      false,
	}
	if s.client != nil && s.client.Tokens != nil {
		if fp := s.client.Tokens.DeviceFingerprint(); fp != "" {
			platform["deviceFingerprint"] = fp
		}
		if iid := s.client.Tokens.InstallationID(); iid != "" {
			platform["installationID"] = iid
		}
	}

	params := map[string]any{
		"connect": connect,
		"environment": map[string]any{
			"workspaceRoot":    wsURI,
			"workingDirectory": wsURI,
			"hostname":         hostname,
			"username":         username,
			"platform":         platform,
			"trees": []map[string]any{
				{
					"displayName": projectDisplay,
					"uri":         wsURI,
				},
			},
			"updatedAt": time.Now().UTC().Format(time.RFC3339),
		},
		"guidance": map[string]any{
			"snapshotId": uuid.NewString(),
			"files":      []any{},
			"isLast":     true,
		},
		"skills": map[string]any{
			"snapshotId": uuid.NewString(),
			"skills":     []any{},
			"isLast":     true,
		},
		"tools": tools,
		"complete": map[string]any{
			"ok": true,
		},
	}

	_, err := s.Request(ctx, "executor_bootstrap", params)
	return err
}

// Reauthorize refreshes the live WebSocket's wsToken authorization before the 5-minute TTL expires.
func (s *ThreadSession) Reauthorize(ctx context.Context, wsToken string) error {
	if strings.TrimSpace(wsToken) == "" {
		return errors.New("amp reauthorize wsToken is empty")
	}
	_, err := s.Request(ctx, "client_reauthorize", map[string]any{
		"wsToken": wsToken,
	})
	return err
}

// extractEventSeq extracts the top-level seq integer from a server event frame if present.
func extractEventSeq(raw json.RawMessage) int {
	if len(raw) == 0 || !bytes.Contains(raw, []byte(`"seq"`)) {
		return 0
	}
	var p struct {
		Seq int `json:"seq"`
	}
	if json.Unmarshal(raw, &p) != nil {
		return 0
	}
	return p.Seq
}

// DrainStaleEvents consumes any buffered server events sitting in eventsCh prior to dispatching a
// new turn. Don't submit results for a lease revoked while the thread was pooled.
func (s *ThreadSession) DrainStaleEvents(ctx context.Context, ackToolIDs map[string]struct{}) error {
	if s == nil {
		return nil
	}
	for {
		select {
		case ev, ok := <-s.eventsCh:
			if !ok {
				return nil
			}
			if seq := extractEventSeq(ev.Raw); seq >= 1 {
				s.AdvanceResumeSeq(seq)
			}
			if ev.Type == "error" {
				var se SimpleErrorEvent
				if json.Unmarshal(ev.Raw, &se) == nil && strings.EqualFold(strings.TrimSpace(se.Code), "ACTOR_STOPPING") {
					s.actorStopping.Store(true)
					continue
				}
			}
			if len(ackToolIDs) == 0 {
				continue
			}
			switch ev.Type {
			case "executor_tool_lease_revoked":
				var rev leaseRevocation
				if json.Unmarshal(ev.Raw, &rev) == nil {
					if _, match := ackToolIDs[rev.ToolCallID]; match {
						return rev.err()
					}
				}
			case "tool_lease":
				var tl ToolLeaseEvent
				if json.Unmarshal(ev.Raw, &tl) == nil {
					if _, match := ackToolIDs[tl.ToolCallID]; match {
						if err := s.AckToolLease(ctx, tl.ToolCallID); err != nil {
							return err
						}
					}
				}
			}
		default:
			return nil
		}
	}
}

// Resume invokes client_resume to subscribe to live thread events and advances the local resume cursor.
func (s *ThreadSession) Resume(ctx context.Context, version int) (json.RawMessage, error) {
	if cur := s.ResumeVersion(); version < cur {
		version = cur
	}
	s.SetResumeVersion(version)
	res, err := s.Request(ctx, "client_resume", map[string]any{
		"version": version,
	})
	if err == nil && len(res) > 0 {
		var meta struct {
			ReplayThroughSeq int `json:"replayThroughSeq"`
		}
		if json.Unmarshal(res, &meta) == nil && meta.ReplayThroughSeq > 0 {
			s.AdvanceResumeSeq(meta.ReplayThroughSeq)
		}
	}
	return res, err
}

// UpdateThreadSettings invokes client_update_thread_settings.
func (s *ThreadSession) UpdateThreadSettings(ctx context.Context, settings map[string]any) error {
	if len(settings) == 0 {
		return nil
	}
	_, err := s.Request(ctx, "client_update_thread_settings", map[string]any{
		"settings": settings,
	})
	return err
}

// AppendUserMessage invokes client_append_user_msg to kick off an inference turn.
func (s *ThreadSession) AppendUserMessage(ctx context.Context, content []map[string]any, agentMode string, archiveAfterTurn bool) (string, error) {
	return s.AppendUserMessageWithID(ctx, NewMessageID(), content, agentMode, archiveAfterTurn)
}

// AppendUserMessageWithID invokes client_append_user_msg using a caller-supplied messageId so
// reconnect replays after actor.stopped / ACTOR_STOPPING remain idempotent.
func (s *ThreadSession) AppendUserMessageWithID(ctx context.Context, msgID string, content []map[string]any, agentMode string, archiveAfterTurn bool) (string, error) {
	if strings.TrimSpace(msgID) == "" {
		msgID = NewMessageID()
	}
	params := map[string]any{
		"content":   content,
		"messageId": msgID,
	}
	if agentMode != "" {
		params["agentMode"] = agentMode
	}
	if archiveAfterTurn {
		params["archiveAfterTurn"] = true
	}
	_, err := s.Request(ctx, "client_append_user_msg", params)
	return msgID, err
}

// AckToolLease synchronously acknowledges a tool_lease to the threadActor.
func (s *ThreadSession) AckToolLease(ctx context.Context, toolCallID string) error {
	ackCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := s.Request(ackCtx, "executor_tool_lease_ack", map[string]any{
		"toolCallId": toolCallID,
	})
	if err != nil {
		return fmt.Errorf("amp acknowledge tool lease %q: %w", toolCallID, err)
	}
	return nil
}

// SendToolResult sends an executor_tool_result back to a paused tool-calling threadActor.
func (s *ThreadSession) SendToolResult(ctx context.Context, toolCallID string, output string, isError bool) error {
	var run map[string]any
	if isError {
		run = map[string]any{
			"status": "error",
			"error": map[string]any{
				"message": output,
			},
		}
	} else {
		run = map[string]any{
			"status": "done",
			"result": output,
		}
	}
	_, err := s.Request(ctx, "executor_tool_result", map[string]any{
		"toolCallId": toolCallID,
		"run":        run,
	})
	return err
}

// Cancel sends client_cancel to abort an active inference turn.
func (s *ThreadSession) Cancel(ctx context.Context) error {
	_, err := s.Request(ctx, "client_cancel", map[string]any{})
	return err
}

// StreamCallbacks receives real-time deltas during a single Amp inference turn.
type StreamCallbacks struct {
	OnTextDelta     func(text string)
	OnThinkingDelta func(thinking string)
	OnSignature     func(sig string)
	OnToolCallDelta func(index int, id, name, argsDelta string)
	// IgnoreToolIDs lists tool_call IDs whose results were just submitted in this turn so any
	// stale replayed tool_lease or assistant message for those IDs after reconnect is ignored.
	IgnoreToolIDs map[string]struct{}
	// IgnoreMessageIDs lists prior-turn assistant message IDs that must never be bound as the
	// current turn if replayed during a mid-turn client_resume.
	IgnoreMessageIDs map[string]struct{}
}

// ToolCallResult captures one finalized assistant tool call from a turn.
type ToolCallResult struct {
	ID   string
	Name string
	Args string
}

// TurnResult holds the finalized output of one inference turn.
type TurnResult struct {
	MessageID  string
	Text       string
	Thinking   string
	Signature  string
	ToolCalls  []ToolCallResult
	Usage      *Usage
	StopReason string // "stop" | "tool_calls" | "cancelled"
	Leases     []ToolLeaseEvent
}

type turnBlockState struct {
	typ       string
	text      string
	thinking  string
	signature string
	toolID    string
	toolName  string
}

// turnAccumulator holds streaming & tool assembly state for one turn across WebSocket reconnects.
type turnAccumulator struct {
	blocks           map[int]*turnBlockState
	tools            turnTools
	res              TurnResult
	gotFinalMsg      bool
	gotToolUse       bool
	emittedText      string
	emittedThinking  string
	emittedSignature string
	ignored          map[string]struct{}
	ignoredMessages  map[string]struct{}
}

func newTurnAccumulator(cb *StreamCallbacks) *turnAccumulator {
	acc := &turnAccumulator{
		blocks: make(map[int]*turnBlockState),
	}
	if cb != nil {
		acc.ignored = cb.IgnoreToolIDs
		acc.ignoredMessages = cb.IgnoreMessageIDs
	}
	return acc
}

// prepareForReconnect clears uncommitted preview/tool state before resuming on a new actor
// WebSocket so both replayed persisted messages and freshly restarted attempts work cleanly
// without duplicating already-emitted text or thinking deltas.
func (acc *turnAccumulator) prepareForReconnect() {
	if acc == nil || acc.gotFinalMsg {
		return
	}
	if acc.emittedText == "" {
		acc.blocks = make(map[int]*turnBlockState)
		acc.tools = turnTools{}
		acc.res.MessageID = ""
		acc.res.Text = ""
		acc.res.Thinking = ""
		acc.res.ToolCalls = nil
		acc.res.Leases = nil
		acc.res.StopReason = ""
		acc.gotToolUse = false
	}
}

func (acc *turnAccumulator) isIgnoredMessage(id string) bool {
	if id == "" || len(acc.ignoredMessages) == 0 {
		return false
	}
	_, skip := acc.ignoredMessages[id]
	return skip
}

// WaitTurn consumes threadActor events until a single turn finishes (idle / tool_lease / error / cancel).
func (s *ThreadSession) WaitTurn(ctx context.Context, cb *StreamCallbacks) (*TurnResult, error) {
	return s.waitTurnWithAccumulator(ctx, cb, newTurnAccumulator(cb))
}

func (s *ThreadSession) waitTurnWithAccumulator(ctx context.Context, cb *StreamCallbacks, acc *turnAccumulator) (*TurnResult, error) {
	if acc == nil {
		acc = newTurnAccumulator(cb)
	}
	var wait turnWait
	defer wait.stop()

	emitText := func(delta string) {
		if delta == "" {
			return
		}
		acc.emittedText += delta
		if cb != nil && cb.OnTextDelta != nil {
			cb.OnTextDelta(delta)
		}
	}
	emitThinking := func(delta string) {
		if delta == "" {
			return
		}
		acc.emittedThinking += delta
		if cb != nil && cb.OnThinkingDelta != nil {
			cb.OnThinkingDelta(delta)
		}
	}
	emitSignature := func(sig string) {
		if sig == "" || sig == acc.emittedSignature {
			return
		}
		acc.emittedSignature = sig
		if cb != nil && cb.OnSignature != nil {
			cb.OnSignature(sig)
		}
	}

	// A lease can precede the first assistant event. It cannot select the
	// message for this turn, nor supply arguments for a different message.
	matchesMessage := func(id string) bool {
		if acc.isIgnoredMessage(id) {
			return false
		}
		if id == "" {
			return true
		}
		if acc.res.MessageID != "" {
			return acc.res.MessageID == id
		}
		acc.res.MessageID = id
		for toolID, lease := range acc.tools.leases {
			if lease.MessageID != "" && lease.MessageID != id {
				delete(acc.tools.leases, toolID)
			}
		}
		if len(acc.tools.leases) == 0 && !acc.gotToolUse {
			wait.stop()
		}
		return true
	}

	hasTools := func() bool { return acc.gotToolUse || (!acc.gotFinalMsg && len(acc.tools.leases) > 0) }
	finish := func() (*TurnResult, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if hasTools() {
			if acc.res.StopReason == "cancelled" || acc.res.StopReason == "length" {
				return nil, fmt.Errorf("amp tool turn interrupted: %s", acc.res.StopReason)
			}
			if !acc.gotFinalMsg {
				for id := range acc.tools.leases {
					if _, ok := acc.tools.byID[id]; !ok {
						return nil, fmt.Errorf("amp lease %q ended without a complete tool identity", id)
					}
				}
				for _, block := range acc.blocks {
					if block.typ == "tool_use" && block.toolID == "" {
						return nil, errors.New("amp tool block ended without an ID")
					}
				}
			}
			calls, err := acc.tools.commit(ctx, cb)
			if err != nil {
				return nil, err
			}
			acc.res.Leases = acc.res.Leases[:0]
			for _, call := range calls {
				if lease, ok := acc.tools.leases[call.ID]; ok {
					acc.res.Leases = append(acc.res.Leases, lease)
				}
			}
			acc.res.ToolCalls = calls
			acc.res.StopReason = "tool_calls"
		}
		maxIdx := -1
		for idx := range acc.blocks {
			if idx > maxIdx {
				maxIdx = idx
			}
		}
		var textBuf, thinkBuf strings.Builder
		for i := 0; i <= maxIdx; i++ {
			b, ok := acc.blocks[i]
			if !ok {
				continue
			}
			switch b.typ {
			case "text":
				textBuf.WriteString(b.text)
			case "thinking":
				thinkBuf.WriteString(b.thinking)
				if b.signature != "" && acc.res.Signature == "" {
					acc.res.Signature = b.signature
				}
			}
		}
		if acc.res.Text == "" && textBuf.Len() > 0 {
			acc.res.Text = textBuf.String()
		}
		if acc.res.Thinking == "" && thinkBuf.Len() > 0 {
			acc.res.Thinking = thinkBuf.String()
		}
		if acc.res.StopReason == "" {
			acc.res.StopReason = "stop"
		}
		resCopy := acc.res
		return &resCopy, nil
	}

	for {
		if wait.draining && wait.remaining == 0 {
			return finish()
		}
		select {
		case <-ctx.Done():
			cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = s.Cancel(cctx)
			cancel()
			return nil, ctx.Err()

		case <-wait.deadline:
			wait.drain(s.eventsCh)

		case ev, ok := <-s.eventsCh:
			if wait.draining {
				wait.remaining--
			}
			if !ok {
				closeErr := s.CloseErr()
				stopping := s.ActorStopping()
				if acc.gotFinalMsg && !hasTools() {
					return finish()
				}
				// Reconnectable actor/socket closures (actor.stopped, ws.going_away, ACTOR_STOPPING)
				// must never silently truncate partial streaming text; return a typed SessionClosedError
				// so outbound.go can reconnect and resume from the last observed seq cursor.
				if stopping || IsReconnectableSessionError(closeErr) {
					return nil, &SessionClosedError{Err: closeErr, ActorStopping: stopping}
				}
				// A closed socket is not a terminal tool event. In particular it
				// must not turn an unfinished call into a successful tool turn.
				if !hasTools() {
					result, err := finish()
					if err != nil || acc.gotFinalMsg || result.Text != "" {
						return result, err
					}
				}
				if closeErr != nil {
					return nil, &SessionClosedError{Err: closeErr}
				}
				return nil, errors.New("amp thread session closed before turn completed")
			}

			if seq := extractEventSeq(ev.Raw); seq >= 1 {
				s.AdvanceResumeSeq(seq)
			}

			switch ev.Type {
			case "delta":
				var d DeltaEvent
				if err := json.Unmarshal(ev.Raw, &d); err != nil {
					continue
				}
				if d.ParentToolCallID != "" || (d.Role != "" && d.Role != "assistant") || replayedTools(d.Blocks, acc.ignored) || !matchesMessage(d.MessageID) {
					continue
				}
				if d.State == "error" && hasTools() {
					return nil, errors.New("amp tool generation failed")
				}
				if d.State == "aborted" || d.State == "cancelled" {
					acc.res.StopReason = "cancelled"
					return finish()
				}
				if acc.gotFinalMsg {
					continue
				}
				if d.Usage != nil {
					acc.res.Usage = d.Usage
				}
				mode := d.ContentMode
				if mode == "" {
					mode = "append"
				}
				for offset, blk := range d.Blocks {
					if _, skip := acc.ignored[blk.ID]; skip && blk.Type == "tool_use" {
						continue
					}
					idx := d.BlockIndex + offset
					cur, exists := acc.blocks[idx]
					if !exists {
						cur = &turnBlockState{typ: blk.Type}
						acc.blocks[idx] = cur
					}
					switch blk.Type {
					case "text":
						if blk.Hidden {
							continue
						}
						cur.typ = "text"
						var delta string
						if mode == "snapshot" {
							if strings.HasPrefix(blk.Text, cur.text) {
								delta = blk.Text[len(cur.text):]
							} else if strings.HasPrefix(blk.Text, acc.emittedText) {
								delta = blk.Text[len(acc.emittedText):]
							} else if strings.HasPrefix(acc.emittedText, blk.Text) {
								delta = ""
							} else {
								delta = blk.Text
							}
							cur.text = blk.Text
						} else {
							delta = blk.Text
							cur.text += blk.Text
						}
						emitText(delta)

					case "thinking":
						cur.typ = "thinking"
						var delta string
						if mode == "snapshot" {
							if strings.HasPrefix(blk.Thinking, cur.thinking) {
								delta = blk.Thinking[len(cur.thinking):]
							} else if strings.HasPrefix(blk.Thinking, acc.emittedThinking) {
								delta = blk.Thinking[len(acc.emittedThinking):]
							} else if strings.HasPrefix(acc.emittedThinking, blk.Thinking) {
								delta = ""
							} else {
								delta = blk.Thinking
							}
							cur.thinking = blk.Thinking
						} else {
							delta = blk.Thinking
							cur.thinking += blk.Thinking
						}
						if blk.Signature != "" && cur.signature != blk.Signature {
							cur.signature = blk.Signature
							emitSignature(blk.Signature)
						}
						emitThinking(delta)

					case "tool_use":
						cur.typ = "tool_use"
						acc.gotToolUse = true
						if blk.ID != "" {
							cur.toolID = blk.ID
						}
						if blk.Name != "" {
							cur.toolName = blk.Name
						}
						var input json.RawMessage
						if blk.Complete != nil && *blk.Complete {
							input = blk.Input
						}
						acc.tools.observe(cur.toolID, cur.toolName, input)
					}
				}
				if d.State == "tool_use" {
					acc.gotToolUse = true
				}
				if hasTools() && (d.State == "tool_use" || d.State == "complete") {
					wait.start(leaseWait)
				} else if len(acc.tools.leases) > 0 && (len(d.Blocks) > 0 || d.State == "generating") {
					wait.start(generationSilence)
				}

			case "message_added", "message_updated":
				var me MessageEvent
				if err := json.Unmarshal(ev.Raw, &me); err != nil {
					continue
				}
				if me.ParentToolUseID != "" || me.Message.ParentToolUseID != "" || me.Message.Role != "assistant" {
					continue
				}
				state := me.Message.State
				if state == nil || replayedTools(me.Message.Content, acc.ignored) || !matchesMessage(me.Message.MessageID) {
					continue
				}
				if state.Type == "cancelled" || state.Type == "aborted" {
					acc.res.StopReason = "cancelled"
					return finish()
				}
				if state.Type != "complete" && state.Type != "tool_use" && state.StopReason != "tool_use" {
					if !acc.gotFinalMsg && len(acc.tools.leases) > 0 && (state.Type == "generating" || state.Type == "streaming") {
						wait.start(generationSilence)
					}
					continue
				}
				if err := acc.tools.snapshot(me.Message.Content, acc.ignored); err != nil {
					return nil, err
				}
				firstFinal := !acc.gotFinalMsg
				acc.gotFinalMsg = true
				acc.gotToolUse = len(acc.tools.calls) > 0
				if !acc.gotToolUse && (state.Type == "tool_use" || state.StopReason == "tool_use") {
					return nil, errors.New("amp tool turn ended without a tool identity")
				}
				acc.res.StopReason = "stop"
				if me.Message.Usage != nil {
					acc.res.Usage = me.Message.Usage
				}

				var textBuf, thinkBuf strings.Builder
				for _, b := range me.Message.Content {
					switch b.Type {
					case "text":
						if !b.Hidden {
							textBuf.WriteString(b.Text)
						}
					case "thinking":
						thinkBuf.WriteString(b.Thinking)
						if b.Signature != "" {
							acc.res.Signature = b.Signature
							emitSignature(b.Signature)
						}
					}
				}
				if fullText := textBuf.String(); fullText != "" {
					if acc.emittedText == "" {
						emitText(fullText)
					} else if strings.HasPrefix(fullText, acc.emittedText) && len(fullText) > len(acc.emittedText) {
						emitText(fullText[len(acc.emittedText):])
					}
					acc.res.Text = fullText
				}
				if fullThink := thinkBuf.String(); fullThink != "" {
					if acc.emittedThinking == "" {
						emitThinking(fullThink)
					} else if strings.HasPrefix(fullThink, acc.emittedThinking) && len(fullThink) > len(acc.emittedThinking) {
						emitThinking(fullThink[len(acc.emittedThinking):])
					}
					acc.res.Thinking = fullThink
				}
				if state.StopReason == "max_tokens" {
					acc.res.StopReason = "length"
					return finish()
				}
				if !acc.gotToolUse {
					return finish()
				}
				if acc.tools.ready() {
					wait.drain(s.eventsCh)
				} else if firstFinal {
					wait.start(leaseWait)
				}

			case "tool_lease":
				var tl ToolLeaseEvent
				if err := json.Unmarshal(ev.Raw, &tl); err != nil {
					continue
				}
				if tl.ParentToolCallID != "" || tl.ToolCallID == "" {
					continue
				}
				// Ignore stale replayed tool_lease for tool calls we already submitted results for.
				if _, ignore := acc.ignored[tl.ToolCallID]; ignore {
					if err := s.AckToolLease(ctx, tl.ToolCallID); err != nil {
						slog.Warn("amp replayed lease acknowledgement failed", "error", err)
					}
					continue
				}
				if acc.isIgnoredMessage(tl.MessageID) {
					continue
				}
				if tl.MessageID != "" && acc.res.MessageID != "" && tl.MessageID != acc.res.MessageID {
					continue
				}
				if _, present := acc.tools.byID[tl.ToolCallID]; acc.gotFinalMsg && !present {
					continue
				}
				// Re-ack duplicates, but never use an unacknowledged lease as input.
				if err := s.AckToolLease(ctx, tl.ToolCallID); err != nil {
					return nil, err
				}
				acc.tools.lease(tl)
				if acc.gotFinalMsg && acc.tools.ready() {
					wait.drain(s.eventsCh)
				} else if !acc.gotFinalMsg && wait.deadline == nil && !wait.draining {
					wait.start(generationSilence)
				}

			case "executor_tool_lease_revoked":
				var rev leaseRevocation
				if json.Unmarshal(ev.Raw, &rev) != nil || rev.ToolCallID == "" {
					continue
				}
				_, called := acc.tools.byID[rev.ToolCallID]
				_, leased := acc.tools.leases[rev.ToolCallID]
				if called || (leased && !acc.gotFinalMsg) {
					return nil, rev.err()
				}
				delete(acc.tools.leases, rev.ToolCallID)

			case "agent_state":
				var as AgentStateEvent
				if err := json.Unmarshal(ev.Raw, &as); err != nil {
					continue
				}
				if acc.isIgnoredMessage(as.MessageID) {
					continue
				}
				if as.MessageID != "" && acc.res.MessageID != "" && as.MessageID != acc.res.MessageID {
					continue
				}
				if as.State == "idle" && (acc.gotFinalMsg || hasTools()) {
					wait.drain(s.eventsCh)
				}

			case "error_set":
				var es ErrorSetEvent
				if err := json.Unmarshal(ev.Raw, &es); err == nil {
					if strings.EqualFold(es.Error.Source, "title-generation") {
						// Background title-generation failure does not fail the main turn.
						continue
					}
					now := time.Now()
					ae := classifyErrorSet(&es, now)
					retryAt := parseFlexibleTimestamp(es.Error.RetryAt, now)
					if !retryAt.IsZero() && retryAt.After(now) && retryAt.Sub(now) <= maxTransientAutoRetryWait && !ae.NonRetryable {
						// Actor is auto-retrying a transient error shortly; keep waiting.
						continue
					}
					if ae.Message != "" {
						return nil, ae
					}
				}
				return nil, fmt.Errorf("amp actor error: %s", string(ev.Raw))

			case "error":
				var se SimpleErrorEvent
				if err := json.Unmarshal(ev.Raw, &se); err == nil {
					if strings.EqualFold(strings.TrimSpace(se.Code), "ACTOR_STOPPING") {
						// Mirrors Amp CLI handleServerMessage: hold state until the socket closes
						// with actor.stopped and triggers reconnect + resume.
						s.actorStopping.Store(true)
						continue
					}
					if se.Message != "" {
						return nil, classifySimpleError(&se)
					}
				}
				return nil, fmt.Errorf("amp server error: %s", string(ev.Raw))

			case "cancelled":
				acc.res.StopReason = "cancelled"
				return finish()
			}
		}
	}
}

func buildRivetWSURL(baseURL, threadID string) string {
	wsBase := strings.Replace(strings.TrimRight(baseURL, "/"), "https://", "wss://", 1)
	wsBase = strings.Replace(wsBase, "http://", "ws://", 1)

	rvtTok := RivetTokenForURL(baseURL)
	q := url.Values{}
	q.Set("rvt-namespace", "default")
	q.Set("rvt-method", "get")
	q.Set("rvt-key", threadID)
	q.Set("rvt-token", rvtTok)
	q.Set("rvt-skip-ready-wait", "true")
	return fmt.Sprintf("%s/actors/gateway/threadActor/websocket/?%s", wsBase, q.Encode())
}

// encodeURIComponent mirrors JS encodeURIComponent (leaves A-Z a-z 0-9 - _ . ! ~ * ' ( ) unescaped).
func encodeURIComponent(s string) string {
	var b strings.Builder
	b.Grow(len(s) * 2)
	const hexChars = "0123456789ABCDEF"
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '!' || c == '~' || c == '*' || c == '\'' || c == '(' || c == ')' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexChars[c>>4])
			b.WriteByte(hexChars[c&0x0F])
		}
	}
	return b.String()
}
