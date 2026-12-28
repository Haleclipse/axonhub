// 职责: 管理 Amp 渠道的 threadActor 会话池，通过对话前缀哈希复用多轮与工具回调会话，并在空闲超时后清理连接。
// 关联文件:
//   llm/transformer/amp/session.go
//   llm/transformer/amp/outbound.go
//   internal/server/biz/channel_llm_amp.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   池化优先复用存活的 WebSocket 会话；若底层 WS 意外断开，保留 threadID 供调用方按原 threadId 重连附着，
//   仅在重连失败时回退到新建 threadActor + /import 导入历史。
//   Tier 3/4 严格要求 toolSig 相等且增量仅包含未提交的尾部消息，防止 /btw、分支/压缩或不同工具集劫持主线程。
//   ephemeral 辅助请求仅在自身工具循环内按 byToolID 临时复用，绝不进入主线程索引，空闲驱逐时自动归档。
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
	defaultPoolIdleTTL       = 30 * time.Minute
	defaultPoolEvictTick     = 1 * time.Minute
	defaultPoolMaxEntries    = 128
	defaultPoolArchiveDelay  = 5 * time.Second
	defaultPoolCancelTimeout = 2 * time.Second
)

// PooledThread represents one threadActor session reusable across turns.
type PooledThread struct {
	mu             sync.Mutex
	threadID       string
	session        *ThreadSession
	client         *Client
	model          string
	system         string
	toolSig        string
	sessionKey     string
	hostname       string
	workspacePath  string
	projectDisplay string
	exactKey       string
	looseKey       string
	msgCount               int
	lastMsgHash            string
	resumeVersion          int
	lastAssistantMessageID string
	ephemeral              bool
	pendingToolIDs map[string]struct{}
	indexedTools   []string
	lastUsed       time.Time

	costMu          sync.Mutex
	lastCostInfo    *ThreadDisplayCostInfo
	lastCostFetchAt time.Time
}

func (pt *PooledThread) isSessionAlive() bool {
	if pt == nil || pt.session == nil {
		return false
	}
	select {
	case <-pt.session.Done():
		return false
	default:
		return true
	}
}

func (pt *PooledThread) getCachedCostInfo() (*ThreadDisplayCostInfo, time.Time) {
	if pt == nil {
		return nil, time.Time{}
	}
	pt.costMu.Lock()
	defer pt.costMu.Unlock()
	return pt.lastCostInfo, pt.lastCostFetchAt
}

func (pt *PooledThread) setCachedCostInfo(info *ThreadDisplayCostInfo, fetchedAt time.Time) {
	if pt == nil || info == nil {
		return
	}
	pt.costMu.Lock()
	pt.lastCostInfo = info
	pt.lastCostFetchAt = fetchedAt
	pt.costMu.Unlock()
}

// ThreadPool holds idle Amp threadActor sessions for a single AxonHub channel.
// Sessions are indexed across four lookup tiers:
//  1. pending tool_call ID (exact match for tool result continuations even if system/tools drift)
//  2. exact conversation prefix (model + system + toolSig + canonical messages)
//  3. system-tolerant conversation prefix (model + canonical messages, when no pending tools)
//  4. explicit client session key (prompt_cache_key / session_id, for multi-turn continuations)
type ThreadPool struct {
	mu        sync.Mutex
	entries   map[string]*PooledThread // exactKey -> pt
	byLoose   map[string]*PooledThread // looseKey -> pt
	byToolID  map[string]*PooledThread // pending toolCallID -> pt
	bySession map[string]*PooledThread // model\0sessionKey -> pt
	idleTTL   time.Duration
	maxSize   int
	stopCh    chan struct{}
	stopped   sync.Once

	costLimitMu          sync.Mutex
	costInfoBlockedUntil time.Time
}

// CanFetchCostInfo reports whether channel-wide threadDisplayCostInfo rate-limit cooldown has elapsed.
func (p *ThreadPool) CanFetchCostInfo(now time.Time) bool {
	if p == nil {
		return true
	}
	p.costLimitMu.Lock()
	defer p.costLimitMu.Unlock()
	return p.costInfoBlockedUntil.IsZero() || !now.Before(p.costInfoBlockedUntil)
}

// MarkCostInfoRateLimited suppresses threadDisplayCostInfo requests across this channel pool until until.
func (p *ThreadPool) MarkCostInfoRateLimited(until time.Time) {
	if p == nil {
		return
	}
	p.costLimitMu.Lock()
	if until.After(p.costInfoBlockedUntil) {
		p.costInfoBlockedUntil = until
	}
	p.costLimitMu.Unlock()
}

// NewThreadPool constructs a ThreadPool and starts its background idle eviction loop.
func NewThreadPool() *ThreadPool {
	p := &ThreadPool{
		entries:   make(map[string]*PooledThread),
		byLoose:   make(map[string]*PooledThread),
		byToolID:  make(map[string]*PooledThread),
		bySession: make(map[string]*PooledThread),
		idleTTL:   defaultPoolIdleTTL,
		maxSize:   defaultPoolMaxEntries,
		stopCh:    make(chan struct{}),
	}
	go p.evictLoop()
	return p
}

func sessionIndexKey(model, sessionKey string) string {
	if sessionKey == "" {
		return ""
	}
	return model + "\x00" + sessionKey
}

func (p *ThreadPool) unlinkLocked(pt *PooledThread) {
	if pt == nil {
		return
	}
	if pt.exactKey != "" && p.entries[pt.exactKey] == pt {
		delete(p.entries, pt.exactKey)
	}
	if pt.looseKey != "" && p.byLoose[pt.looseKey] == pt {
		delete(p.byLoose, pt.looseKey)
	}
	if sk := sessionIndexKey(pt.model, pt.sessionKey); sk != "" && p.bySession[sk] == pt {
		delete(p.bySession, sk)
	}
	for _, tid := range pt.indexedTools {
		if p.byToolID[tid] == pt {
			delete(p.byToolID, tid)
		}
	}
	pt.indexedTools = nil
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
	for _, pt := range p.entries {
		items = append(items, pt)
	}
	for _, pt := range items {
		p.unlinkLocked(pt)
	}
	p.mu.Unlock()

	for _, pt := range items {
		pt.closeSession(pt.ephemeral)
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
	for _, pt := range p.entries {
		if now.Sub(pt.lastUsed) > p.idleTTL {
			expired = append(expired, pt)
		}
	}
	for _, pt := range expired {
		p.unlinkLocked(pt)
	}
	p.mu.Unlock()

	for _, pt := range expired {
		pt.closeSession(pt.ephemeral)
	}
}

// Checkout removes and returns a matching live non-ephemeral PooledThread across all 4 lookup tiers.
// Returned PooledThread is locked by the caller until Unlock().
func (p *ThreadPool) Checkout(model, systemPrompt, toolSig, sessionKey string, conv []ampMessage) (*PooledThread, []ampMessage, bool) {
	return p.checkout(model, systemPrompt, toolSig, sessionKey, conv, false)
}

func (p *ThreadPool) checkout(model, systemPrompt, toolSig, sessionKey string, conv []ampMessage, ephemeral bool) (*PooledThread, []ampMessage, bool) {
	if p == nil || len(conv) <= 1 {
		return nil, nil, false
	}

	p.mu.Lock()
	var (
		pt    *PooledThread
		trail []ampMessage
	)

	// Tier 1: Direct pending tool_call ID match (most reliable for agent tool loops).
	// Allow trailing text-only <system-reminder>/<system-notice>/<irc> envelopes after tool results
	// (e.g. omp todo reminders, background job completion notices, or inter-agent IRC notifications),
	// which outbound.go folds into the last SendToolResult so the live thread stays unbroken.
	// Genuine user interjections or image attachments after tool results still skip reuse so
	// cold-start /import delivers them atomically.
	lastAssistantIdx := -1
	for i := len(conv) - 1; i >= 0; i-- {
		if conv[i].Role == "assistant" {
			lastAssistantIdx = i
			break
		}
	}
	if lastAssistantIdx >= 0 && lastAssistantIdx < len(conv)-1 {
		candidateTrail := conv[lastAssistantIdx+1:]
		if trailToolsWithOptionalSystemEnvelopes(candidateTrail) {
			for _, tm := range candidateTrail {
				if tm.Role != "tool" || tm.ToolCallID == "" {
					continue
				}
				if cand, ok := p.byToolID[tm.ToolCallID]; ok &&
					cand.model == model &&
					cand.ephemeral == ephemeral &&
					(cand.toolSig == "" || toolSig != "") {
					p.unlinkLocked(cand)
					pt = cand
					trail = candidateTrail
					break
				}
			}
		}
	}

	// Ephemeral requests (e.g. /btw) may only resume their own pending tool-loop thread via Tier 1;
	// they must never match main conversation threads via Tier 2/3/4.
	if pt == nil && !ephemeral {
		// Tier 2: Exact prefix match (model + system + toolSig + canonical messages).
		for prefixLen := len(conv) - 1; prefixLen >= 1; prefixLen-- {
			candidateTrail := conv[prefixLen:]
			if !trailOnlyUsers(candidateTrail) && !trailToolsWithOptionalSystemEnvelopes(candidateTrail) {
				break
			}
			key := conversationKey(model, systemPrompt, toolSig, conv[:prefixLen])
			cand, ok := p.entries[key]
			if !ok || cand.ephemeral {
				continue
			}
			if len(cand.indexedTools) > 0 {
				if !trailToolsWithOptionalSystemEnvelopes(candidateTrail) || !trailMatchesPendingTool(candidateTrail, cand.pendingToolIDs) {
					continue
				}
			} else if !trailOnlyUsers(candidateTrail) {
				continue
			}
			p.unlinkLocked(cand)
			pt = cand
			trail = candidateTrail
			break
		}
	}

	// Tier 3: System-tolerant conversation prefix match (handles dynamic timestamps/reminders in system prompt).
	// Require exact toolSig equality and a user-only trail so /btw (read-only tool subset) or stale
	// prefixes can never hijack or desynchronize a main thread.
	if pt == nil && !ephemeral {
		for prefixLen := len(conv) - 1; prefixLen >= 2; prefixLen-- {
			candidateTrail := conv[prefixLen:]
			if !trailOnlyUsers(candidateTrail) {
				break
			}
			lkey := looseConversationKey(model, conv[:prefixLen])
			if cand, ok := p.byLoose[lkey]; ok &&
				!cand.ephemeral &&
				len(cand.indexedTools) == 0 &&
				cand.toolSig == toolSig {
				p.unlinkLocked(cand)
				pt = cand
				trail = candidateTrail
				break
			}
		}
	}

	// Tier 4: Explicit client session key (prompt_cache_key / session_id) for multi-turn continuations.
	// Require exact toolSig equality, a trailing user turn, and matching immediately preceding
	// assistant message hash so compacted/branched/side-channel sessions cannot drift while still
	// tolerating clients that drop earlier ephemeral <system-reminder> messages on replay.
	if pt == nil && !ephemeral && sessionKey != "" {
		if cand, ok := p.bySession[sessionIndexKey(model, sessionKey)]; ok &&
			!cand.ephemeral &&
			len(cand.indexedTools) == 0 &&
			cand.toolSig == toolSig {
			if cand.lastMsgHash != "" {
				if len(conv) >= 2 &&
					conv[len(conv)-1].Role == "user" &&
					conv[len(conv)-2].Role == "assistant" &&
					canonicalMessageHash(conv[len(conv)-2]) == cand.lastMsgHash &&
					(cand.msgCount == 0 || len(conv) >= cand.msgCount-2) {
					p.unlinkLocked(cand)
					pt = cand
					trail = conv[len(conv)-1:]
				}
			} else if cand.msgCount > 0 && cand.msgCount < len(conv) {
				candidateTrail := conv[cand.msgCount:]
				if trailOnlyUsers(candidateTrail) {
					p.unlinkLocked(cand)
					pt = cand
					trail = candidateTrail
				}
			}
		}
	}

	p.mu.Unlock()

	if pt == nil {
		return nil, nil, false
	}

	pt.mu.Lock()
	if pt.threadID == "" && pt.session != nil {
		pt.threadID = pt.session.ThreadID()
	}
	if pt.threadID == "" && pt.session == nil {
		pt.mu.Unlock()
		return nil, nil, false
	}
	return pt, trail, true
}

// Put stores a healthy PooledThread back into the pool under all applicable lookup indexes.
func (p *ThreadPool) Put(exactKey, looseKey string, pt *PooledThread) {
	if p == nil || pt == nil || exactKey == "" {
		return
	}
	pt.lastUsed = time.Now()

	var evicted []*PooledThread
	p.mu.Lock()
	p.unlinkLocked(pt)

	if prev, ok := p.entries[exactKey]; ok && prev != pt {
		p.unlinkLocked(prev)
		evicted = append(evicted, prev)
	}
	pt.exactKey = exactKey
	p.entries[exactKey] = pt

	if !pt.ephemeral {
		if looseKey != "" {
			pt.looseKey = looseKey
			p.byLoose[looseKey] = pt
		}
		if sk := sessionIndexKey(pt.model, pt.sessionKey); sk != "" {
			p.bySession[sk] = pt
		}
	}
	pt.indexedTools = pt.indexedTools[:0]
	for tid := range pt.pendingToolIDs {
		if tid == "" {
			continue
		}
		p.byToolID[tid] = pt
		pt.indexedTools = append(pt.indexedTools, tid)
	}

	if p.maxSize > 0 && len(p.entries) > p.maxSize {
		var oldest *PooledThread
		for _, v := range p.entries {
			if v == pt {
				continue
			}
			if oldest == nil || v.lastUsed.Before(oldest.lastUsed) {
				oldest = v
			}
		}
		if oldest != nil {
			p.unlinkLocked(oldest)
			evicted = append(evicted, oldest)
		}
	}
	p.mu.Unlock()

	for _, ev := range evicted {
		ev.closeSession(ev.ephemeral)
	}
}

func (pt *PooledThread) closeSession(archive bool) {
	pt.mu.Lock()
	sess := pt.session
	client := pt.client
	hasPendingTools := len(pt.pendingToolIDs) > 0
	pt.session = nil
	pt.mu.Unlock()

	if sess == nil {
		return
	}
	tid := sess.ThreadID()
	// If the evicted thread is still paused waiting on a local tool lease, send client_cancel
	// before disconnecting so Amp transitions out of "Running tool / Reconnect Amp CLI" cleanly.
	if hasPendingTools {
		select {
		case <-sess.Done():
		default:
			cctx, cancel := context.WithTimeout(context.Background(), defaultPoolCancelTimeout)
			_ = sess.Cancel(cctx)
			cancel()
		}
	}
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
	writeCanonicalMessages(h, msgs)
	return hex.EncodeToString(h.Sum(nil))
}

func looseConversationKey(model string, msgs []ampMessage) string {
	h := sha256.New()
	h.Write([]byte(model))
	h.Write([]byte{0})
	writeCanonicalMessages(h, msgs)
	return hex.EncodeToString(h.Sum(nil))
}

func canonicalMessageHash(m ampMessage) string {
	h := sha256.New()
	writeCanonicalMessages(h, []ampMessage{m})
	return hex.EncodeToString(h.Sum(nil))
}

func trailOnlyUsers(trail []ampMessage) bool {
	if len(trail) == 0 {
		return false
	}
	for _, m := range trail {
		if m.Role != "user" {
			return false
		}
	}
	return true
}

func trailToolsWithOptionalSystemEnvelopes(trail []ampMessage) bool {
	if len(trail) == 0 || trail[0].Role != "tool" {
		return false
	}
	seenUser := false
	for _, m := range trail {
		switch m.Role {
		case "tool":
			if seenUser {
				return false
			}
		case "user":
			if len(m.Images) > 0 || !isSystemEnvelopeOnly(m.Text) {
				return false
			}
			seenUser = true
		default:
			return false
		}
	}
	return true
}

func trailMatchesPendingTool(trail []ampMessage, pending map[string]struct{}) bool {
	if len(pending) == 0 {
		return false
	}
	for _, m := range trail {
		if m.Role != "tool" || m.ToolCallID == "" {
			continue
		}
		if _, ok := pending[m.ToolCallID]; ok {
			return true
		}
	}
	return false
}

func writeCanonicalMessages(h interface{ Write([]byte) (int, error) }, msgs []ampMessage) {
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
	_, _ = h.Write(b)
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
