// 职责: 管理 Amp 渠道的 threadActor 会话池，通过对话前缀哈希复用多轮与工具回调会话，并在空闲超时后清理连接。
// 关联文件:
//   llm/transformer/amp/session.go
//   llm/transformer/amp/outbound.go
//   internal/server/biz/channel_llm_amp.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   池化仅复用存活的 WebSocket 会话；若检测到断线则回退到新建 threadActor + /import 导入历史。
//   后台空闲清理 goroutine 必须带顶层 defer recover() 防止意外崩溃。

package amp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"time"
)

const (
	defaultPoolIdleTTL      = 10 * time.Minute
	defaultPoolEvictTick    = 1 * time.Minute
	defaultPoolMaxEntries   = 128
	defaultPoolArchiveDelay = 5 * time.Second
)

// PooledThread represents one live threadActor session keyed by conversation prefix.
type PooledThread struct {
	mu             sync.Mutex
	session        *ThreadSession
	client         *Client
	model          string
	system         string
	toolSig        string
	hostname       string
	workspacePath  string
	projectDisplay string
	pendingToolIDs map[string]struct{}
	lastUsed       time.Time
}

// ThreadPool holds idle live Amp threadActor sessions for a single AxonHub channel.
type ThreadPool struct {
	mu      sync.Mutex
	entries map[string]*PooledThread
	idleTTL time.Duration
	maxSize int
	stopCh  chan struct{}
	stopped sync.Once
}

// NewThreadPool constructs a ThreadPool and starts its background idle eviction loop.
func NewThreadPool() *ThreadPool {
	p := &ThreadPool{
		entries: make(map[string]*PooledThread),
		idleTTL: defaultPoolIdleTTL,
		maxSize: defaultPoolMaxEntries,
		stopCh:  make(chan struct{}),
	}
	go p.evictLoop()
	return p
}

// Close stops background eviction and closes all pooled WebSocket sessions.
func (p *ThreadPool) Close() {
	if p == nil {
		return
	}
	p.stopped.Do(func() {
		close(p.stopCh)
	})
	p.mu.Lock()
	items := make([]*PooledThread, 0, len(p.entries))
	for k, pt := range p.entries {
		items = append(items, pt)
		delete(p.entries, k)
	}
	p.mu.Unlock()

	for _, pt := range items {
		pt.closeSession(false)
	}
}

func (p *ThreadPool) evictLoop() {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("amp thread pool evictLoop panic", "panic", r)
		}
	}()

	ticker := time.NewTicker(defaultPoolEvictTick)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			p.evictExpired(time.Now())
		}
	}
}

func (p *ThreadPool) evictExpired(now time.Time) {
	p.mu.Lock()
	var expired []*PooledThread
	for k, pt := range p.entries {
		if now.Sub(pt.lastUsed) > p.idleTTL {
			delete(p.entries, k)
			expired = append(expired, pt)
		}
	}
	p.mu.Unlock()

	for _, pt := range expired {
		pt.closeSession(false)
	}
}

// Checkout removes and returns the longest-prefix matching PooledThread for conv[:len-1..1].
// Returned PooledThread is locked by the caller until Unlock().
func (p *ThreadPool) Checkout(model, systemPrompt, toolSig string, conv []ampMessage) (*PooledThread, []ampMessage, bool) {
	if p == nil || len(conv) <= 1 {
		return nil, nil, false
	}

	p.mu.Lock()
	var (
		pt    *PooledThread
		trail []ampMessage
	)
	for prefixLen := len(conv) - 1; prefixLen >= 1; prefixLen-- {
		key := conversationKey(model, systemPrompt, toolSig, conv[:prefixLen])
		if cand, ok := p.entries[key]; ok {
			delete(p.entries, key)
			pt = cand
			trail = conv[prefixLen:]
			break
		}
	}
	p.mu.Unlock()

	if pt == nil {
		return nil, nil, false
	}

	pt.mu.Lock()
	if pt.session == nil {
		pt.mu.Unlock()
		return nil, nil, false
	}
	select {
	case <-pt.session.Done():
		pt.mu.Unlock()
		return nil, nil, false
	default:
		return pt, trail, true
	}
}

// Put stores a healthy PooledThread back into the pool under its updated conversation prefix key.
func (p *ThreadPool) Put(key string, pt *PooledThread) {
	if p == nil || pt == nil || key == "" {
		return
	}
	pt.lastUsed = time.Now()

	var evicted *PooledThread
	p.mu.Lock()
	if prev, ok := p.entries[key]; ok && prev != pt {
		evicted = prev
	}
	p.entries[key] = pt
	if p.maxSize > 0 && len(p.entries) > p.maxSize {
		var oldestKey string
		var oldestTime time.Time
		for k, v := range p.entries {
			if k == key {
				continue
			}
			if oldestKey == "" || v.lastUsed.Before(oldestTime) {
				oldestKey = k
				oldestTime = v.lastUsed
			}
		}
		if oldestKey != "" {
			evicted = p.entries[oldestKey]
			delete(p.entries, oldestKey)
		}
	}
	p.mu.Unlock()

	if evicted != nil {
		evicted.closeSession(false)
	}
}

func (pt *PooledThread) closeSession(archive bool) {
	pt.mu.Lock()
	sess := pt.session
	client := pt.client
	pt.session = nil
	pt.mu.Unlock()

	if sess == nil {
		return
	}
	tid := sess.ThreadID()
	_ = sess.Close()
	if archive && client != nil && tid != "" {
		ctx, cancel := context.WithTimeout(context.Background(), defaultPoolArchiveDelay)
		_ = client.ArchiveThread(ctx, tid)
		cancel()
	}
}

func conversationKey(model, system, toolSig string, msgs []ampMessage) string {
	h := sha256.New()
	h.Write([]byte(model))
	h.Write([]byte{0})
	h.Write([]byte(system))
	h.Write([]byte{0})
	h.Write([]byte(toolSig))
	h.Write([]byte{0})
	// Canonicalize messages so multi-turn reuse matches even when clients strip
	// thinking/signature blocks or reformat tool call JSON whitespace.
	canonical := make([]ampMessage, len(msgs))
	for i, m := range msgs {
		cm := ampMessage{
			Role:       m.Role,
			Text:       m.Text,
			Images:     m.Images,
			ToolCallID: m.ToolCallID,
			IsError:    m.IsError,
		}
		if len(m.ToolCalls) > 0 {
			cm.ToolCalls = make([]ampToolCall, len(m.ToolCalls))
			for j, tc := range m.ToolCalls {
				cm.ToolCalls[j] = ampToolCall{
					ID:        tc.ID,
					Name:      tc.Name,
					Arguments: canonicalizeJSONArgs(tc.Arguments),
				}
			}
		}
		canonical[i] = cm
	}
	b, _ := json.Marshal(canonical)
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

func canonicalizeJSONArgs(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "{}"
	}
	var v any
	if err := json.Unmarshal([]byte(trimmed), &v); err != nil {
		return trimmed
	}
	b, err := json.Marshal(v)
	if err != nil {
		return trimmed
	}
	return string(b)
}
