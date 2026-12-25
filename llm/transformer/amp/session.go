// 职责: 实现 Amp RivetKit threadActor Raw WebSocket JSON-RPC 2.0 会话客户端（连接、心跳、bootstrap、同步 tool_lease ack、流式事件读取）。
// 关联文件:
//   llm/transformer/amp/constants.go
//   llm/transformer/amp/auth.go
//   llm/transformer/amp/client.go
//   llm/transformer/amp/pool.go
//   llm/transformer/amp/outbound.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   RivetKit 协议要求 Sec-WebSocket-Protocol 携带 rivet_conn_params.<encodeURIComponent(json)>，
//   连接建立后每 5 秒发送文本帧 "ping" 维持心跳，并在 5 分钟 wsToken 过期前周期性调用 client_reauthorize 续期。
//   收到 tool_lease 事件时必须在读循环中同步发送 executor_tool_lease_ack，避免与随后的 executor_tool_result 竞态。
//   所有自建 goroutine 必须带顶层 defer recover() 防护。

package amp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
)

func init() {
	wsReauthBaseIntervalNs.Store(int64(255 * time.Second))
	wsReauthJitterNs.Store(int64(15 * time.Second))
	wsReauthRetryDelayNs.Store(int64(15 * time.Second))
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
	Type                  string          `json:"type"`
	BlockState            string          `json:"blockState,omitempty"`
	Text                  string          `json:"text,omitempty"`
	Hidden                bool            `json:"hidden,omitempty"`
	Thinking              string          `json:"thinking,omitempty"`
	Signature             string          `json:"signature,omitempty"`
	Data                  string          `json:"data,omitempty"` // redacted_thinking
	ID                    string          `json:"id,omitempty"`   // tool_use
	Name                  string          `json:"name,omitempty"` // tool_use
	Complete              *bool           `json:"complete,omitempty"`
	Input                 json.RawMessage `json:"input,omitempty"`
	InputPartialJSON      *struct{ JSON string `json:"json"` } `json:"inputPartialJSON,omitempty"`
	InputPartialJSONDelta *struct{ JSON string `json:"json"` } `json:"inputPartialJSONDelta,omitempty"`
	Metadata              json.RawMessage `json:"metadata,omitempty"`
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

// ErrorSetEvent models Amp's real "error_set" notification.
type ErrorSetEvent struct {
	Type  string `json:"type"`
	Seq   int    `json:"seq"`
	Error struct {
		Message          string `json:"message"`
		Code             string `json:"code,omitempty"`
		RetryAt          int64  `json:"retryAt,omitempty"`
		Attempt          int    `json:"attempt,omitempty"`
		ModelProvider    string `json:"modelProvider,omitempty"`
		UpstreamProvider string `json:"upstreamProvider,omitempty"`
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
	closeErr  error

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

func (s *ThreadSession) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.cancel()
		err = s.conn.Close(websocket.StatusNormalClosure, "client disconnect")
		close(s.closedCh)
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
			s.closeErr = err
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
		return nil, fmt.Errorf("ws closed while awaiting %s: %v", method, s.closeErr)
	case resp, ok := <-ch:
		if !ok {
			return nil, fmt.Errorf("ws closed before response to %s", method)
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("amp rpc %s error (%d): %s", method, resp.Error.Code, resp.Error.Message)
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

// DrainStaleEvents consumes any buffered server events sitting in eventsCh prior to dispatching a
// new turn on a reused or re-attached session, acknowledging stale tool leases in ackToolIDs.
func (s *ThreadSession) DrainStaleEvents(ctx context.Context, ackToolIDs map[string]struct{}) {
	if s == nil {
		return
	}
	for {
		select {
		case ev, ok := <-s.eventsCh:
			if !ok {
				return
			}
			if ev.Type == "tool_lease" && len(ackToolIDs) > 0 {
				var tl ToolLeaseEvent
				if json.Unmarshal(ev.Raw, &tl) == nil && tl.ToolCallID != "" {
					if _, match := ackToolIDs[tl.ToolCallID]; match {
						ackCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
						_ = s.AckToolLease(ackCtx, tl.ToolCallID)
						cancel()
					}
				}
			}
		default:
			return
		}
	}
}

// Resume invokes client_resume to subscribe to live thread events.
func (s *ThreadSession) Resume(ctx context.Context, version int) (json.RawMessage, error) {
	return s.Request(ctx, "client_resume", map[string]any{
		"version": version,
	})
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
	msgID := NewMessageID()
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
	_, err := s.Request(ctx, "executor_tool_lease_ack", map[string]any{
		"toolCallId": toolCallID,
	})
	return err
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

// WaitTurn consumes threadActor events until a single turn finishes (idle / tool_lease / error / cancel).
func (s *ThreadSession) WaitTurn(ctx context.Context, cb *StreamCallbacks) (*TurnResult, error) {
	type blockState struct {
		typ         string
		text        string
		thinking    string
		signature   string
		toolID      string
		toolName    string
		argsJSON    string
		toolIndex   int
		argsEmitted bool
	}

	blocks := make(map[int]*blockState)
	toolBlockByID := make(map[string]*blockState)
	emittedToolIDs := make(map[string]bool)
	nextToolIdx := 0

	var (
		res             TurnResult
		gotFinalMsg     bool
		gotToolUse      bool
		expectedToolIDs = make(map[string]struct{})
		leasedToolIDs   = make(map[string]struct{})
		leaseWaitTimer  *time.Timer
		leaseWaitCh     <-chan time.Time
	)

	stopLeaseTimer := func() {
		if leaseWaitTimer != nil {
			leaseWaitTimer.Stop()
			leaseWaitTimer = nil
			leaseWaitCh = nil
		}
	}
	defer stopLeaseTimer()

	emitToolArgsOnce := func(idx int, id, name, args string) {
		if id != "" && emittedToolIDs[id] {
			return
		}
		if args == "" {
			args = "{}"
		}
		if id != "" {
			emittedToolIDs[id] = true
			if b, ok := toolBlockByID[id]; ok {
				b.argsEmitted = true
				b.argsJSON = args
				if idx < 0 {
					idx = b.toolIndex
				}
			}
		}
		if idx < 0 {
			idx = nextToolIdx
			nextToolIdx++
		}
		if cb != nil && cb.OnToolCallDelta != nil {
			cb.OnToolCallDelta(idx, id, name, args)
		}
	}

	flushUnemittedToolArgs := func() {
		maxIdx := -1
		for idx := range blocks {
			if idx > maxIdx {
				maxIdx = idx
			}
		}
		for i := 0; i <= maxIdx; i++ {
			b, ok := blocks[i]
			if !ok || b.typ != "tool_use" || b.argsEmitted {
				continue
			}
			if b.toolIndex < 0 {
				b.toolIndex = nextToolIdx
				nextToolIdx++
			}
			args := b.argsJSON
			if args == "" {
				args = "{}"
			}
			b.argsEmitted = true
			if b.toolID != "" {
				emittedToolIDs[b.toolID] = true
			}
			if cb != nil && cb.OnToolCallDelta != nil {
				cb.OnToolCallDelta(b.toolIndex, b.toolID, b.toolName, args)
			}
		}
	}

	buildResultFromBlocks := func() {
		flushUnemittedToolArgs()
		maxIdx := -1
		for idx := range blocks {
			if idx > maxIdx {
				maxIdx = idx
			}
		}
		var textBuf, thinkBuf strings.Builder
		var calls []ToolCallResult
		for i := 0; i <= maxIdx; i++ {
			b, ok := blocks[i]
			if !ok {
				continue
			}
			switch b.typ {
			case "text":
				textBuf.WriteString(b.text)
			case "thinking":
				thinkBuf.WriteString(b.thinking)
				if b.signature != "" && res.Signature == "" {
					res.Signature = b.signature
				}
			case "tool_use":
				args := b.argsJSON
				if args == "" {
					args = "{}"
				}
				calls = append(calls, ToolCallResult{
					ID:   b.toolID,
					Name: b.toolName,
					Args: args,
				})
			}
		}
		if res.Text == "" && textBuf.Len() > 0 {
			res.Text = textBuf.String()
		}
		if res.Thinking == "" && thinkBuf.Len() > 0 {
			res.Thinking = thinkBuf.String()
		}
		if len(res.ToolCalls) == 0 && len(calls) > 0 {
			res.ToolCalls = calls
		}
	}

	allLeasesReceived := func() bool {
		if len(expectedToolIDs) == 0 {
			return len(leasedToolIDs) > 0
		}
		for id := range expectedToolIDs {
			if _, ok := leasedToolIDs[id]; !ok {
				return false
			}
		}
		return true
	}

	for {
		select {
		case <-ctx.Done():
			cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = s.Cancel(cctx)
			cancel()
			return nil, ctx.Err()

		case <-leaseWaitCh:
			buildResultFromBlocks()
			if res.StopReason == "" {
				res.StopReason = "tool_calls"
			}
			return &res, nil

		case ev, ok := <-s.eventsCh:
			if !ok {
				buildResultFromBlocks()
				if gotFinalMsg || res.Text != "" || len(res.ToolCalls) > 0 {
					if res.StopReason == "" {
						res.StopReason = "stop"
					}
					return &res, nil
				}
				if s.closeErr != nil {
					return nil, fmt.Errorf("amp thread session closed: %w", s.closeErr)
				}
				return nil, errors.New("amp thread session closed before turn completed")
			}

			switch ev.Type {
			case "delta":
				var d DeltaEvent
				if err := json.Unmarshal(ev.Raw, &d); err != nil {
					continue
				}
				if d.ParentToolCallID != "" {
					continue
				}
				if d.MessageID != "" {
					res.MessageID = d.MessageID
				}
				if d.Usage != nil {
					res.Usage = d.Usage
				}
				mode := d.ContentMode
				if mode == "" {
					mode = "append"
				}
				for offset, blk := range d.Blocks {
					idx := d.BlockIndex + offset
					cur, exists := blocks[idx]
					if !exists {
						cur = &blockState{typ: blk.Type, toolIndex: -1}
						blocks[idx] = cur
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
							} else {
								delta = blk.Text
							}
							cur.text = blk.Text
						} else {
							delta = blk.Text
							cur.text += blk.Text
						}
						if delta != "" && cb != nil && cb.OnTextDelta != nil {
							cb.OnTextDelta(delta)
						}

					case "thinking":
						cur.typ = "thinking"
						var delta string
						if mode == "snapshot" {
							if strings.HasPrefix(blk.Thinking, cur.thinking) {
								delta = blk.Thinking[len(cur.thinking):]
							} else {
								delta = blk.Thinking
							}
							cur.thinking = blk.Thinking
						} else {
							delta = blk.Thinking
							cur.thinking += blk.Thinking
						}
						if blk.Signature != "" {
							if cur.signature != blk.Signature {
								cur.signature = blk.Signature
								if cb != nil && cb.OnSignature != nil {
									cb.OnSignature(blk.Signature)
								}
							}
						}
						if delta != "" && cb != nil && cb.OnThinkingDelta != nil {
							cb.OnThinkingDelta(delta)
						}

					case "tool_use":
						cur.typ = "tool_use"
						gotToolUse = true
						if blk.ID != "" {
							cur.toolID = blk.ID
							expectedToolIDs[blk.ID] = struct{}{}
							toolBlockByID[blk.ID] = cur
						}
						if blk.Name != "" {
							cur.toolName = blk.Name
						}
						if cur.toolIndex < 0 && cur.toolID != "" && cur.toolName != "" {
							cur.toolIndex = nextToolIdx
							nextToolIdx++
							// Emit opening call identity immediately; withhold arguments until
							// Amp delivers the authoritative complete JSON input so truncated
							// inputPartialJSONDelta chunks can never corrupt downstream JSON.
							if cb != nil && cb.OnToolCallDelta != nil {
								cb.OnToolCallDelta(cur.toolIndex, cur.toolID, cur.toolName, "")
							}
						}
						if blk.InputPartialJSONDelta != nil && blk.InputPartialJSONDelta.JSON != "" {
							cur.argsJSON += blk.InputPartialJSONDelta.JSON
						} else if blk.InputPartialJSON != nil && blk.InputPartialJSON.JSON != "" {
							cur.argsJSON = blk.InputPartialJSON.JSON
						}
						if blk.Complete != nil && *blk.Complete {
							full := cur.argsJSON
							if len(blk.Input) > 0 && string(blk.Input) != "null" {
								full = string(blk.Input)
							}
							if full == "" {
								full = "{}"
							}
							cur.argsJSON = full
							if !cur.argsEmitted {
								emitToolArgsOnce(cur.toolIndex, cur.toolID, cur.toolName, full)
							}
						}
					}
				}
				if d.State == "tool_use" {
					gotToolUse = true
				}
				if d.State == "aborted" {
					res.StopReason = "cancelled"
					buildResultFromBlocks()
					return &res, nil
				}

			case "message_added", "message_updated":
				var me MessageEvent
				if err := json.Unmarshal(ev.Raw, &me); err != nil {
					continue
				}
				if me.ParentToolUseID != "" || me.Message.Role != "assistant" {
					continue
				}
				// Guard against replayed historical assistant tool_use messages after a reconnect/resume.
				if cb != nil && len(cb.IgnoreToolIDs) > 0 {
					msgToolCount := 0
					ignoredCount := 0
					for _, b := range me.Message.Content {
						if b.Type == "tool_use" && b.ID != "" {
							msgToolCount++
							if _, ignore := cb.IgnoreToolIDs[b.ID]; ignore {
								ignoredCount++
							}
						}
					}
					if msgToolCount > 0 && ignoredCount == msgToolCount {
						continue
					}
				}
				gotFinalMsg = true
				if me.Message.MessageID != "" {
					res.MessageID = me.Message.MessageID
				}
				if me.Message.Usage != nil {
					res.Usage = me.Message.Usage
				}

				var textBuf, thinkBuf strings.Builder
				var calls []ToolCallResult
				for _, b := range me.Message.Content {
					switch b.Type {
					case "text":
						if !b.Hidden {
							textBuf.WriteString(b.Text)
						}
					case "thinking":
						thinkBuf.WriteString(b.Thinking)
						if b.Signature != "" {
							res.Signature = b.Signature
						}
					case "tool_use":
						gotToolUse = true
						argsStr := "{}"
						if len(b.Input) > 0 && string(b.Input) != "null" {
							argsStr = string(b.Input)
						}
						if b.ID != "" {
							expectedToolIDs[b.ID] = struct{}{}
						}
						calls = append(calls, ToolCallResult{
							ID:   b.ID,
							Name: b.Name,
							Args: argsStr,
						})
					}
				}
				if textBuf.Len() > 0 {
					if res.Text == "" && len(blocks) == 0 && cb != nil && cb.OnTextDelta != nil {
						cb.OnTextDelta(textBuf.String())
					}
					res.Text = textBuf.String()
				}
				if thinkBuf.Len() > 0 {
					if res.Thinking == "" && len(blocks) == 0 && cb != nil && cb.OnThinkingDelta != nil {
						cb.OnThinkingDelta(thinkBuf.String())
					}
					res.Thinking = thinkBuf.String()
				}
				if len(calls) > 0 {
					gotToolUse = true
					res.ToolCalls = calls
					for _, c := range calls {
						toolIdx := -1
						if b, ok := toolBlockByID[c.ID]; ok {
							toolIdx = b.toolIndex
						}
						emitToolArgsOnce(toolIdx, c.ID, c.Name, c.Args)
					}
				}

				if me.Message.State != nil && me.Message.State.StopReason != "" {
					switch me.Message.State.StopReason {
					case "tool_use":
						res.StopReason = "tool_calls"
					case "max_tokens":
						res.StopReason = "length"
					default:
						res.StopReason = "stop"
					}
				}

				if gotToolUse || len(calls) > 0 {
					res.StopReason = "tool_calls"
					if allLeasesReceived() {
						buildResultFromBlocks()
						return &res, nil
					}
					if leaseWaitTimer == nil {
						leaseWaitTimer = time.NewTimer(1500 * time.Millisecond)
						leaseWaitCh = leaseWaitTimer.C
					}
				} else if me.Message.State != nil && me.Message.State.Type == "complete" {
					buildResultFromBlocks()
					if res.StopReason == "" {
						res.StopReason = "stop"
					}
					return &res, nil
				} else if me.Message.State != nil && me.Message.State.Type == "cancelled" {
					buildResultFromBlocks()
					res.StopReason = "cancelled"
					return &res, nil
				}

			case "tool_lease":
				var tl ToolLeaseEvent
				if err := json.Unmarshal(ev.Raw, &tl); err != nil {
					continue
				}
				if tl.ParentToolCallID != "" {
					continue
				}
				// Ignore stale replayed tool_lease for tool calls we already submitted results for.
				if cb != nil && len(cb.IgnoreToolIDs) > 0 {
					if _, ignore := cb.IgnoreToolIDs[tl.ToolCallID]; ignore {
						ackCtx, ackCancel := context.WithTimeout(ctx, 5*time.Second)
						_ = s.AckToolLease(ackCtx, tl.ToolCallID)
						ackCancel()
						continue
					}
				}
				res.Leases = append(res.Leases, tl)
				leasedToolIDs[tl.ToolCallID] = struct{}{}
				gotToolUse = true

				// Acknowledge synchronously before yielding tool_calls to avoid racing with SendToolResult.
				ackCtx, ackCancel := context.WithTimeout(ctx, 5*time.Second)
				_ = s.AckToolLease(ackCtx, tl.ToolCallID)
				ackCancel()

				if gotFinalMsg && allLeasesReceived() {
					buildResultFromBlocks()
					res.StopReason = "tool_calls"
					return &res, nil
				}
				if leaseWaitTimer == nil {
					leaseWaitTimer = time.NewTimer(1500 * time.Millisecond)
					leaseWaitCh = leaseWaitTimer.C
				}

			case "agent_state":
				var as AgentStateEvent
				if err := json.Unmarshal(ev.Raw, &as); err != nil {
					continue
				}
				if as.State == "idle" && (gotFinalMsg || res.Text != "" || len(res.ToolCalls) > 0) {
					buildResultFromBlocks()
					if len(res.ToolCalls) > 0 {
						res.StopReason = "tool_calls"
					} else if res.StopReason == "" {
						res.StopReason = "stop"
					}
					return &res, nil
				}

			case "error_set":
				var es ErrorSetEvent
				if err := json.Unmarshal(ev.Raw, &es); err == nil {
					if es.Error.RetryAt > 0 {
						// Actor is auto-retrying; keep waiting unless fatal.
						continue
					}
					if es.Error.Message != "" {
						return nil, fmt.Errorf("amp actor error [%s] (provider=%s/%s): %s", es.Error.Code, es.Error.ModelProvider, es.Error.UpstreamProvider, es.Error.Message)
					}
				}
				return nil, fmt.Errorf("amp actor error: %s", string(ev.Raw))

			case "error":
				var se SimpleErrorEvent
				if err := json.Unmarshal(ev.Raw, &se); err == nil && se.Message != "" {
					return nil, fmt.Errorf("amp server error [%s]: %s", se.Code, se.Message)
				}
				return nil, fmt.Errorf("amp server error: %s", string(ev.Raw))

			case "cancelled":
				res.StopReason = "cancelled"
				buildResultFromBlocks()
				return &res, nil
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
