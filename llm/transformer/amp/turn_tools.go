// 职责: 按工具 ID 收集 Amp 回合的最终参数，整组校验后再向下游提交。
// 关联文件:
//   llm/transformer/amp/session.go
//   llm/transformer/amp/stream.go
// 注意事项:
//   inputPartialJSON 及其增量可能缺少尾部，语法合法也不能证明它们是最终输入。

package amp

import (
	"encoding/json"
	"errors"
	"fmt"
)

// The order is the order of tool introductions, not lease arrival. Don't open
// a Responses item until we can send its arguments: opening the next item closes it.
type turnTools struct {
	calls  []pendingCall
	byID   map[string]int
	leases map[string]ToolLeaseEvent
}

type pendingCall struct {
	id, name string
	input    json.RawMessage
}

func (t *turnTools) observe(id, name string, input json.RawMessage) {
	if id == "" {
		return // A later block may still supply the identity.
	}
	if t.byID == nil {
		t.byID = make(map[string]int)
	}
	i, ok := t.byID[id]
	if !ok {
		i = len(t.calls)
		t.byID[id] = i
		t.calls = append(t.calls, pendingCall{id: id})
	}
	call := &t.calls[i]
	if name != "" {
		call.name = name
	}
	if objectInput(input) {
		call.input = input
	}
}

// RawMessage is taken from an already decoded WS envelope. A string containing
// JSON, null or a missing field is not a tool input object. Explicit {} is valid.
func objectInput(input json.RawMessage) bool {
	return len(input) > 0 && input[0] == '{'
}

func (t *turnTools) lease(event ToolLeaseEvent) {
	if t.leases == nil {
		t.leases = make(map[string]ToolLeaseEvent)
	}
	if old, ok := t.leases[event.ToolCallID]; ok && objectInput(old.Args) {
		return
	}
	t.leases[event.ToolCallID] = event
}

func (t *turnTools) resolve(call pendingCall) pendingCall {
	lease := t.leases[call.id]
	if call.name == "" {
		call.name = lease.ToolName
	}
	if call.input == nil && (lease.ToolName == "" || lease.ToolName == call.name) && objectInput(lease.Args) {
		call.input = lease.Args
	}
	return call
}

func (t *turnTools) ready() bool {
	if len(t.calls) == 0 || len(t.leases) < len(t.calls) {
		return false
	}
	for _, call := range t.calls {
		if _, ok := t.leases[call.id]; !ok {
			return false
		}
		if c := t.resolve(call); c.name == "" || c.input == nil {
			return false
		}
	}
	return true
}

func (t *turnTools) commit(cb *StreamCallbacks) ([]ToolCallResult, error) {
	if len(t.calls) == 0 {
		return nil, errors.New("amp tool turn ended without a tool identity")
	}
	calls := make([]ToolCallResult, len(t.calls))
	for i, pending := range t.calls {
		call := t.resolve(pending)
		if call.name == "" || !json.Valid(call.input) {
			return nil, fmt.Errorf("amp tool call %q ended without a complete name and input object", call.id)
		}
		calls[i] = ToolCallResult{ID: call.id, Name: call.name, Args: string(call.input)}
	}
	if cb != nil && cb.OnToolCallDelta != nil {
		for i, call := range calls {
			cb.OnToolCallDelta(i, call.ID, call.Name, call.Args)
		}
	}
	return calls, nil
}
