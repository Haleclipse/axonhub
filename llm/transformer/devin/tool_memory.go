// 职责: 维护 Devin 会话级有界内存状态（轮次序号、system 移入 user 记忆、压缩请求的最近工具列表）。
// 关联文件:
//   llm/transformer/devin/request.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   所有映射均有上限，超出时淘汰最旧条目，避免长生命周期网关内存无界增长。

package devin

import (
	"sync"
)

const (
	maxSessionEntries = 4096
	maxPolicyEntries  = 4096
	maxToolMemEntries = 1024
)

// SessionState keeps bounded per-channel in-memory session state.
type SessionState struct {
	mu           sync.Mutex
	turns        map[string]uint64
	turnOrder    []string
	systemInUser map[string]struct{}
	policyOrder  []string
	tools        map[string][]ToolSpec
	toolOrder    []string
}

// NewSessionState creates an empty bounded session tracker.
func NewSessionState() *SessionState {
	return &SessionState{
		turns:        make(map[string]uint64),
		systemInUser: make(map[string]struct{}),
		tools:        make(map[string][]ToolSpec),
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

// RememberTools saves the latest non-empty tool list for a session (used by compaction requests).
func (s *SessionState) RememberTools(sessionID string, tools []ToolSpec) {
	if s == nil || sessionID == "" || len(tools) == 0 {
		return
	}
	copied := make([]ToolSpec, len(tools))
	copy(copied, tools)

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tools[sessionID]; !exists && len(s.toolOrder) >= maxToolMemEntries {
		evict := s.toolOrder[0]
		s.toolOrder = s.toolOrder[1:]
		delete(s.tools, evict)
	} else if !exists {
		s.toolOrder = append(s.toolOrder, sessionID)
	}
	s.tools[sessionID] = copied
}

// RecallTools returns a copy of the last remembered tool list for sessionID, if any.
func (s *SessionState) RecallTools(sessionID string) []ToolSpec {
	if s == nil || sessionID == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	saved := s.tools[sessionID]
	if len(saved) == 0 {
		return nil
	}
	copied := make([]ToolSpec, len(saved))
	copy(copied, saved)
	return copied
}
