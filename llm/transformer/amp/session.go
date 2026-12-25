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
//   且连接建立后必须每 5 秒发送文本帧 "ping" 维持心跳。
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

// ServerEvent is a parsed JSON-RPC 2.0 server notification from threadActor.
type ServerEvent struct {
	Method string
	Raw    json.RawMessage
}

// Usage mirrors Amp's BVe usage object inside assistant message_added events.
type Usage struct {
	Model                    string `json:"model"`
	ReasoningEffort          string `json:"reasoningEffort,omitempty"`
	MaxInputTokens           int64  `json:"maxInputTokens"`
	InputTokens              int64  `json:"inputTokens"`
	OutputTokens             int64  `json:"outputTokens"`
	CacheCreationInputTokens *int64 `json:"cacheCreationInputTokens"`
	CacheReadInputTokens     *int64 `json:"cacheReadInputTokens"`
	TotalInputTokens         int64  `json:"totalInputTokens"`
	ThinkingBudget           int64  `json:"thinkingBudget,omitempty"`
	ReasoningOutputTokens    int64  `json:"reasoningOutputTokens,omitempty"`
	Estimated                bool   `json:"estimated,omitempty"`
}

// ContentBlock represents one block inside an Amp assistant message.
type ContentBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Thinking  string          `json:"thinking,omitempty"`
	Signature string          `json:"signature,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
}

// AssistantMessage models an Amp assistant message payload.
type AssistantMessage struct {
	Role      string          `json:"role"`
	MessageID string          `json:"messageId"`
	Content   []ContentBlock  `json:"content"`
	Usage     *Usage          `json:"usage,omitempty"`
	State     json.RawMessage `json:"state,omitempty"`
}

// MessageDeltaEvent models Amp's streaming message_delta notification.
type MessageDeltaEvent struct {
	Type  string `json:"type"`
	Index int    `json:"index"`
	Delta struct {
		Type       string          `json:"type"`
		Index      int             `json:"index"`
		Text       string          `json:"text,omitempty"`
		Thinking   string          `json:"thinking,omitempty"`
		Signature  string          `json:"signature,omitempty"`
		PartialJSN string          `json:"partial_json,omitempty"`
		Block      json.RawMessage `json:"block,omitempty"`
	} `json:"delta"`
}

// MessageAddedEvent models Amp's message_added notification.
type MessageAddedEvent struct {
	Type    string          `json:"type"`
	Index   int             `json:"index"`
	Message json.RawMessage `json:"message"`
}

// ToolLeaseEvent models Amp's tool_lease notification requesting local execution of a tool.
type ToolLeaseEvent struct {
	Type       string          `json:"type"`
	ToolCallID string          `json:"toolCallId"`
	ToolName   string          `json:"toolName"`
	Args       json.RawMessage `json:"args"`
}

// StateChangedEvent models Amp's state_changed notification.
type StateChangedEvent struct {
	Type  string `json:"type"`
	State struct {
		State   string `json:"state"` // idle | streaming | executing_tools | error | ...
		Message string `json:"message,omitempty"`
		Error   *struct {
			Message string `json:"message"`
			Code    string `json:"code,omitempty"`
		} `json:"error,omitempty"`
	} `json:"state"`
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
	client.Tokens.ApplyAmpHeaders(hdr, true)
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
		if err := json.Unmarshal(data, &envelope); err != nil {
			continue
		}

		// JSON-RPC 2.0 response to a pending request.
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

		// JSON-RPC 2.0 server notification.
		if envelope.Method != "" {
			s.handleServerNotification(envelope.Method, envelope.Params)
			continue
		}

		// Raw typed event fallback.
		if envelope.Type != "" {
			s.emitEvent(ServerEvent{Method: envelope.Type, Raw: json.RawMessage(data)})
		}
	}
}

func (s *ThreadSession) handleServerNotification(method string, params json.RawMessage) {
	if method == "event" && len(params) > 0 {
		var inner struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(params, &inner) == nil && inner.Type != "" {
			s.emitEvent(ServerEvent{Method: inner.Type, Raw: params})
			return
		}
	}
	s.emitEvent(ServerEvent{Method: method, Raw: params})
}

func (s *ThreadSession) emitEvent(ev ServerEvent) {
	if ev.Method == "executor_connected" {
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
		typ       string
		text      string
		thinking  string
		signature string
		toolID    string
		toolName  string
		argsJSON  string
		toolIndex int
	}

	blocks := make(map[int]*blockState)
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

	buildResultFromBlocks := func() {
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

			switch ev.Method {
			case "message_delta":
				var md MessageDeltaEvent
				if err := json.Unmarshal(ev.Raw, &md); err != nil {
					continue
				}
				d := md.Delta
				idx := d.Index
				switch d.Type {
				case "content_block_start":
					var blk ContentBlock
					_ = json.Unmarshal(d.Block, &blk)
					bs := &blockState{typ: blk.Type}
					switch blk.Type {
					case "text":
						bs.text = blk.Text
						if blk.Text != "" && cb != nil && cb.OnTextDelta != nil {
							cb.OnTextDelta(blk.Text)
						}
					case "thinking":
						bs.thinking = blk.Thinking
						bs.signature = blk.Signature
						if blk.Thinking != "" && cb != nil && cb.OnThinkingDelta != nil {
							cb.OnThinkingDelta(blk.Thinking)
						}
					case "tool_use":
						bs.toolID = blk.ID
						bs.toolName = blk.Name
						bs.toolIndex = nextToolIdx
						nextToolIdx++
						gotToolUse = true
						if blk.ID != "" {
							expectedToolIDs[blk.ID] = struct{}{}
						}
						if cb != nil && cb.OnToolCallDelta != nil {
							cb.OnToolCallDelta(bs.toolIndex, bs.toolID, bs.toolName, "")
						}
					}
					blocks[idx] = bs

				case "text_delta":
					bs, ok := blocks[idx]
					if !ok {
						bs = &blockState{typ: "text"}
						blocks[idx] = bs
					}
					bs.text += d.Text
					if d.Text != "" && cb != nil && cb.OnTextDelta != nil {
						cb.OnTextDelta(d.Text)
					}

				case "thinking_delta":
					bs, ok := blocks[idx]
					if !ok {
						bs = &blockState{typ: "thinking"}
						blocks[idx] = bs
					}
					bs.thinking += d.Thinking
					if d.Thinking != "" && cb != nil && cb.OnThinkingDelta != nil {
						cb.OnThinkingDelta(d.Thinking)
					}

				case "signature_delta":
					bs, ok := blocks[idx]
					if !ok {
						bs = &blockState{typ: "thinking"}
						blocks[idx] = bs
					}
					bs.signature += d.Signature
					if d.Signature != "" && cb != nil && cb.OnSignature != nil {
						cb.OnSignature(d.Signature)
					}

				case "input_json_delta":
					bs, ok := blocks[idx]
					if !ok {
						bs = &blockState{typ: "tool_use", toolIndex: nextToolIdx}
						nextToolIdx++
						blocks[idx] = bs
					}
					bs.argsJSON += d.PartialJSN
					if d.PartialJSN != "" && cb != nil && cb.OnToolCallDelta != nil {
						cb.OnToolCallDelta(bs.toolIndex, bs.toolID, bs.toolName, d.PartialJSN)
					}
				}

			case "message_added":
				var ma MessageAddedEvent
				if err := json.Unmarshal(ev.Raw, &ma); err != nil {
					continue
				}
				var msg AssistantMessage
				if err := json.Unmarshal(ma.Message, &msg); err != nil || msg.Role != "assistant" {
					continue
				}
				gotFinalMsg = true
				res.MessageID = msg.MessageID
				if msg.Usage != nil {
					res.Usage = msg.Usage
				}

				var textBuf, thinkBuf strings.Builder
				var calls []ToolCallResult
				for _, b := range msg.Content {
					switch b.Type {
					case "text":
						textBuf.WriteString(b.Text)
					case "thinking":
						thinkBuf.WriteString(b.Thinking)
						if b.Signature != "" {
							res.Signature = b.Signature
						}
					case "tool_use":
						gotToolUse = true
						argsStr := "{}"
						if len(b.Input) > 0 {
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
					res.ToolCalls = calls
				}

				var st struct {
					Type       string `json:"type"`
					StopReason string `json:"stopReason"`
				}
				if json.Unmarshal(msg.State, &st) == nil && st.StopReason != "" {
					switch st.StopReason {
					case "tool_use":
						res.StopReason = "tool_calls"
					case "max_tokens":
						res.StopReason = "length"
					default:
						res.StopReason = "stop"
					}
				}

				if gotToolUse && allLeasesReceived() {
					buildResultFromBlocks()
					res.StopReason = "tool_calls"
					return &res, nil
				}
				if gotToolUse && leaseWaitTimer == nil {
					leaseWaitTimer = time.NewTimer(5 * time.Second)
					leaseWaitCh = leaseWaitTimer.C
				}

			case "tool_lease":
				var tl ToolLeaseEvent
				if err := json.Unmarshal(ev.Raw, &tl); err != nil {
					continue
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
					leaseWaitTimer = time.NewTimer(3 * time.Second)
					leaseWaitCh = leaseWaitTimer.C
				}

			case "state_changed":
				var sc StateChangedEvent
				if err := json.Unmarshal(ev.Raw, &sc); err != nil {
					continue
				}
				switch sc.State.State {
				case "idle":
					if gotFinalMsg || res.Text != "" || len(res.ToolCalls) > 0 {
						buildResultFromBlocks()
						if len(res.ToolCalls) > 0 {
							res.StopReason = "tool_calls"
						} else if res.StopReason == "" {
							res.StopReason = "stop"
						}
						return &res, nil
					}
				case "error":
					msg := sc.State.Message
					if sc.State.Error != nil && sc.State.Error.Message != "" {
						msg = sc.State.Error.Message
					}
					if msg == "" {
						msg = "amp thread actor entered error state"
					}
					return nil, errors.New(msg)
				}

			case "error":
				var se SimpleErrorEvent
				if err := json.Unmarshal(ev.Raw, &se); err == nil && se.Message != "" {
					return nil, fmt.Errorf("amp server error [%s]: %s", se.Code, se.Message)
				}
				return nil, fmt.Errorf("amp server error: %s", string(ev.Raw))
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
