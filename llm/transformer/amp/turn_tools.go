// 职责: 按工具 ID 收集 Amp 回合的最终参数，整组校验后再向下游提交。
// 关联文件:
//   llm/transformer/amp/session.go
// 注意事项:
//   inputPartialJSON 及其增量可能缺少尾部，语法合法也不能证明它们是最终输入。

package amp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const (
	leaseWait         = 1500 * time.Millisecond
	generationSilence = 15 * time.Second
)

// A lease can arrive while the model is still generating a sibling. Only a
// terminal signal starts the short wait. Without it, allow recovery after a
// quiet period, extended by progress on this message.
type turnWait struct {
	timer     *time.Timer
	deadline  <-chan time.Time
	draining  bool
	remaining int
}

func (w *turnWait) start(d time.Duration) {
	if w.timer == nil {
		w.timer = time.NewTimer(d)
	} else {
		w.timer.Reset(d)
	}
	w.deadline = w.timer.C
	w.draining = false
}

func (w *turnWait) stop() {
	if w.timer != nil {
		w.timer.Stop()
	}
	w.deadline = nil
	w.draining = false
}

// WaitTurn is the only reader. Snapshot the backlog so an already queued
// final, cancellation or revocation wins without chasing an unbounded producer.
func (w *turnWait) drain(events <-chan ServerEvent) {
	if !w.draining {
		w.deadline = nil
		w.draining = true
		w.remaining = len(events)
	}
}

var errLeaseRevoked = errors.New("amp tool lease revoked")

type leaseRevocation struct {
	ToolCallID string `json:"toolCallId"`
	Reason     string `json:"reason"`
}

func (r leaseRevocation) err() error {
	return fmt.Errorf("%w for %q: %s", errLeaseRevoked, r.ToolCallID, r.Reason)
}

// After reconnect the actor may repeat the tool turn just answered. Filter it
// before binding the current message ID, including when it arrives as deltas.
func replayedTools(blocks []ContentBlock, ignored map[string]struct{}) bool {
	if len(ignored) == 0 {
		return false
	}
	found := false
	for _, b := range blocks {
		if b.Type == "tool_use" {
			if _, ok := ignored[b.ID]; !ok {
				return false
			}
			found = true
		}
	}
	return found
}

// Use snapshot order, or introduction order if the snapshot was lost. Don't open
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
		if call.name != "" && call.name != name {
			call.input = nil
		}
		call.name = name
	}
	if objectInput(input) {
		call.input = input
	}
}

// A stored assistant message replaces the preview, including its membership
// and order. Only carry a completed input across for the same ID and tool.
func (t *turnTools) snapshot(content []ContentBlock, ignore map[string]struct{}) error {
	next := turnTools{leases: t.leases}
	for _, b := range content {
		if b.Type != "tool_use" {
			continue
		}
		if b.ID == "" {
			return errors.New("amp final tool call has no ID")
		}
		if _, skip := ignore[b.ID]; skip {
			continue
		}
		if _, duplicate := next.byID[b.ID]; duplicate {
			return fmt.Errorf("amp duplicate final tool call %q", b.ID)
		}
		input := b.Input
		if b.Complete != nil && !*b.Complete {
			input = nil
		}
		next.observe(b.ID, b.Name, input)
		if i, ok := t.byID[b.ID]; ok {
			prev := t.calls[i]
			call := &next.calls[len(next.calls)-1]
			if call.name == "" {
				call.name = prev.name
			}
			if call.input == nil && (prev.name == "" || call.name == prev.name) {
				call.input = prev.input
			}
		}
	}
	*t = next
	return nil
}

// RawMessage is taken from an already decoded WS envelope. A string containing
// JSON, null or a missing field is not a tool input object. Explicit {} is valid.
func objectInput(input json.RawMessage) bool {
	input = bytes.TrimSpace(input)
	return len(input) > 0 && input[0] == '{' && json.Valid(input)
}

func (t *turnTools) lease(event ToolLeaseEvent) {
	if t.leases == nil {
		t.leases = make(map[string]ToolLeaseEvent)
	}
	if old, ok := t.leases[event.ToolCallID]; ok && old.Args != nil {
		return
	}
	if !objectInput(event.Args) {
		event.Args = nil
	}
	t.leases[event.ToolCallID] = event
}

func (t *turnTools) resolve(call pendingCall) pendingCall {
	lease := t.leases[call.id]
	if call.name == "" {
		call.name = lease.ToolName
	}
	if lease.ToolName != "" && lease.ToolName != call.name {
		call.input = nil
	} else if call.input == nil {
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

func (t *turnTools) commit(ctx context.Context, cb *StreamCallbacks) ([]ToolCallResult, error) {
	if len(t.calls) == 0 {
		return nil, errors.New("amp tool turn ended without a tool identity")
	}
	calls := make([]ToolCallResult, len(t.calls))
	for i, pending := range t.calls {
		call := t.resolve(pending)
		if call.name == "" || call.input == nil {
			return nil, fmt.Errorf("amp tool call %q ended without a complete name and input object", call.id)
		}
		calls[i] = ToolCallResult{ID: call.id, Name: call.name, Args: string(call.input)}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cb != nil && cb.OnToolCallDelta != nil {
		for i, call := range calls {
			cb.OnToolCallDelta(i, call.ID, call.Name, call.Args)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
	}
	return calls, nil
}
