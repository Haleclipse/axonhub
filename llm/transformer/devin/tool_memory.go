// 职责: 维护 Devin 会话级有界内存状态（轮次序号、system 移入 user 记忆、压缩请求的最近工具及说明列表）。
// 关联文件:
//   llm/transformer/devin/request.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   所有映射均有上限，超出时先清理过期条目再淘汰最旧条目，避免长生命周期网关内存无界增长。
//   工具记忆按 (prompt_cache_key, model, leading_system) 区分并保留 3 小时 TTL，同时保存 tools/docs/routes，
//   以确保压缩请求补回工具后系统提示中的 # Tool descriptions 保持一致，从而命中上游缓存。

package devin

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"sync"
	"time"
)

const (
	maxSessionEntries = 4096
	maxPolicyEntries  = 4096
	maxToolMemEntries = 256
	toolMemoryTTL     = 3 * time.Hour
)

type rememberedToolsEntry struct {
	tools  []ToolSpec
	docs   []toolDoc
	routes map[string]ToolRouteKV
	seenAt time.Time
}

// SessionState keeps bounded per-channel in-memory session state.
type SessionState struct {
	mu           sync.Mutex
	turns        map[string]uint64
	turnOrder    []string
	systemInUser map[string]struct{}
	policyOrder  []string
	tools        map[string]rememberedToolsEntry
	restored     uint64
}

// NewSessionState creates an empty bounded session tracker.
func NewSessionState() *SessionState {
	return &SessionState{
		turns:        make(map[string]uint64),
		systemInUser: make(map[string]struct{}),
		tools:        make(map[string]rememberedToolsEntry),
	}
}

// NextTurn increments and returns the zero-based turn index for sessionID.
func (s *SessionState) NextTurn(sessionID string) uint64 {
	if s == nil || sessionID == "" {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	cur, ok := s.turns[sessionID]
	if !ok {
		if len(s.turnOrder) >= maxSessionEntries {
			evict := s.turnOrder[0]
			s.turnOrder = s.turnOrder[1:]
			delete(s.turns, evict)
		}
		s.turnOrder = append(s.turnOrder, sessionID)
		s.turns[sessionID] = 1
		return 0
	}
	s.turns[sessionID] = cur + 1
	return cur
}

// SystemInUser reports whether policyKey previously hit a system-prompt content policy error.
func (s *SessionState) SystemInUser(policyKey string) bool {
	if s == nil || policyKey == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.systemInUser[policyKey]
	return ok
}

// MarkSystemInUser remembers that policyKey should move system_prompt into the first user turn.
func (s *SessionState) MarkSystemInUser(policyKey string) {
	if s == nil || policyKey == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.systemInUser[policyKey]; exists {
		return
	}
	if len(s.policyOrder) >= maxPolicyEntries {
		evict := s.policyOrder[0]
		s.policyOrder = s.policyOrder[1:]
		delete(s.systemInUser, evict)
	}
	s.policyOrder = append(s.policyOrder, policyKey)
	s.systemInUser[policyKey] = struct{}{}
}

func toolMemoryKey(promptCacheKey, model, leadingSystem string) string {
	if promptCacheKey == "" {
		return ""
	}
	h := sha256.New()
	var lenBuf [8]byte
	for _, part := range []string{promptCacheKey, model, leadingSystem} {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(part)))
		h.Write(lenBuf[:])
		h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func cloneRoutes(src map[string]ToolRouteKV) map[string]ToolRouteKV {
	if len(src) == 0 {
		return make(map[string]ToolRouteKV)
	}
	dst := make(map[string]ToolRouteKV, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// RememberTools saves the latest non-empty tool list, docs, and routes scoped to
// (promptCacheKey, model, leadingSystem), matching cpr-devin's tool_memory.rs.
func (s *SessionState) RememberTools(promptCacheKey, model, leadingSystem string, ts *toolSet, now time.Time) {
	if s == nil || ts == nil || len(ts.tools) == 0 {
		return
	}
	key := toolMemoryKey(promptCacheKey, model, leadingSystem)
	if key == "" {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}

	toolsCopy := make([]ToolSpec, len(ts.tools))
	copy(toolsCopy, ts.tools)
	docsCopy := make([]toolDoc, len(ts.docs))
	copy(docsCopy, ts.docs)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.tools[key] = rememberedToolsEntry{
		tools:  toolsCopy,
		docs:   docsCopy,
		routes: cloneRoutes(ts.routes),
		seenAt: now,
	}
	if len(s.tools) > maxToolMemEntries {
		for k, entry := range s.tools {
			if now.Sub(entry.seenAt) > toolMemoryTTL {
				delete(s.tools, k)
			}
		}
	}
	for len(s.tools) > maxToolMemEntries {
		var oldestKey string
		var oldestTime time.Time
		first := true
		for k, entry := range s.tools {
			if first || entry.seenAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = entry.seenAt
				first = false
			}
		}
		if oldestKey == "" {
			break
		}
		delete(s.tools, oldestKey)
	}
}

// RecallTools restores remembered tools/docs/routes when within TTL.
func (s *SessionState) RecallTools(promptCacheKey, model, leadingSystem string, now time.Time) ([]ToolSpec, []toolDoc, map[string]ToolRouteKV, bool) {
	if s == nil {
		return nil, nil, nil, false
	}
	key := toolMemoryKey(promptCacheKey, model, leadingSystem)
	if key == "" {
		return nil, nil, nil, false
	}
	if now.IsZero() {
		now = time.Now()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.tools[key]
	if !ok || len(entry.tools) == 0 || now.Sub(entry.seenAt) > toolMemoryTTL {
		return nil, nil, nil, false
	}
	s.restored++

	toolsCopy := make([]ToolSpec, len(entry.tools))
	copy(toolsCopy, entry.tools)
	docsCopy := make([]toolDoc, len(entry.docs))
	copy(docsCopy, entry.docs)
	return toolsCopy, docsCopy, cloneRoutes(entry.routes), true
}

// RestoredCount returns how many times remembered tools were restored for tool-less requests.
func (s *SessionState) RestoredCount() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.restored
}
