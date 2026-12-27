// 职责: 定义 Amp 执行器内部流事件协议，并将事件流实时转换为 AxonHub 统一 llm.Response 增量切片。
// 关联文件:
//   llm/transformer/amp/aggregate.go
//   llm/transformer/amp/outbound.go
//   llm/transformer/amp/session.go
//   llm/modelname/model.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   流事件类型为 JSON 格式（meta / delta / tool_call / finish / done / error），既供 TransformStream 实时消费，
//   也供 AggregateStreamChunks 与 modelname.FromEvent 离线还原与模型审计。

package amp

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/samber/lo"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/streams"
)

const (
	ampEventMeta       = "amp.meta"
	ampEventDelta      = "amp.delta"
	ampEventToolCall   = "amp.tool_call"
	ampEventFinish     = "amp.finish"
	ampEventEnrichment = "amp.enrichment"
	ampEventDone       = "amp.done"
	ampEventError      = "amp.error"
)

type ampMetaPayload struct {
	ThreadID         string   `json:"thread_id"`
	ThreadURL        string   `json:"thread_url"`
	CostBreakdownURL string   `json:"cost_breakdown_url"`
	SessionMode      string   `json:"session_mode"` // new | reused | imported
	Hostname         string   `json:"hostname"`
	WorkingDirectory string   `json:"working_directory"`
	ProjectDisplay   string   `json:"project_display"`
	RequestedModel   string   `json:"requested_model"`
	CustomToolNames  []string `json:"custom_tool_names,omitempty"`
	Created          int64    `json:"created"`
}

type ampDeltaPayload struct {
	Text      string `json:"text,omitempty"`
	Thinking  string `json:"thinking,omitempty"`
	Signature string `json:"signature,omitempty"`
}

type ampToolCallPayload struct {
	Index     int    `json:"index"`
	ID        string `json:"id,omitempty"`
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

type ampFinishPayload struct {
	MessageID     string `json:"message_id,omitempty"`
	UpstreamModel string `json:"upstream_model,omitempty"`
	RawUpstream   string `json:"raw_upstream_model,omitempty"`
	StopReason    string `json:"stop_reason"`
	Usage         *Usage `json:"usage,omitempty"`
}

type ampEnrichmentPayload struct {
	BillingRoute    string                 `json:"billing_route,omitempty"`
	PaidCreditsUsed bool                   `json:"paid_credits_used,omitempty"`
	ModelRouting    []ModelRoutingEntry    `json:"model_routing,omitempty"`
	CostInfo        *ThreadDisplayCostInfo `json:"cost_info,omitempty"`
	ContextAnalysis *ContextAnalysis       `json:"context_analysis,omitempty"`
}

type ampErrorPayload struct {
	Message    string `json:"message"`
	Code       string `json:"code,omitempty"`
	StatusCode int    `json:"status_code,omitempty"`
	ErrorType  string `json:"error_type,omitempty"`
}

func makeAmpStreamEvent(evType string, payload any) *httpclient.StreamEvent {
	b, _ := json.Marshal(payload)
	return &httpclient.StreamEvent{
		Type: evType,
		Data: b,
	}
}

// NormalizeUpstreamModel reconciles Amp's short usage.model (e.g. "gpt-6-luna") with the
// requested provider/model ID (e.g. "openai/gpt-6-luna") without hiding real model swaps.
func NormalizeUpstreamModel(requestedModel, reportedModel string) string {
	reported := strings.TrimSpace(reportedModel)
	if reported == "" {
		return ""
	}
	req := strings.TrimSpace(requestedModel)
	if req == "" || reported == req {
		return reported
	}
	if _, suffix, ok := strings.Cut(req, "/"); ok && strings.EqualFold(suffix, reported) {
		return req
	}
	return reported
}

func toLLMUsage(u *Usage) *llm.Usage {
	if u == nil {
		return nil
	}
	promptTokens := u.TotalInputTokens
	if promptTokens == 0 {
		promptTokens = u.InputTokens
		if u.CacheReadInputTokens != nil {
			promptTokens += *u.CacheReadInputTokens
		}
		if u.CacheCreationInputTokens != nil {
			promptTokens += *u.CacheCreationInputTokens
		}
	}
	out := &llm.Usage{
		PromptTokens:     promptTokens,
		CompletionTokens: u.OutputTokens,
		TotalTokens:      promptTokens + u.OutputTokens,
	}
	if (u.CacheReadInputTokens != nil && *u.CacheReadInputTokens > 0) ||
		(u.CacheCreationInputTokens != nil && *u.CacheCreationInputTokens > 0) {
		details := &llm.PromptTokensDetails{}
		if u.CacheReadInputTokens != nil {
			details.CachedTokens = *u.CacheReadInputTokens
		}
		if u.CacheCreationInputTokens != nil {
			details.WriteCachedTokens = *u.CacheCreationInputTokens
		}
		out.PromptTokensDetails = details
	}
	if u.ReasoningOutputTokens > 0 {
		out.CompletionTokensDetails = &llm.CompletionTokensDetails{
			ReasoningTokens: u.ReasoningOutputTokens,
		}
	}
	return out
}

func mapStopReason(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "tool_calls", "tool_use":
		return "tool_calls"
	case "length", "max_tokens":
		return "length"
	default:
		return "stop"
	}
}

// ampEventStream converts raw Amp StreamEvents into unified *llm.Response stream chunks.
type ampEventStream struct {
	source        streams.Stream[*httpclient.StreamEvent]
	model         string
	id            string
	created       int64
	sentRole      bool
	customTools   map[string]struct{}
	customBuffers map[int]*ampCustomToolBuffer
	customOrder   []int
	queue         []*llm.Response
	current       *llm.Response
	err           error
}

type ampCustomToolBuffer struct {
	index   int
	id      string
	name    string
	args    strings.Builder
	opened  bool
	flushed bool
}

func newAmpEventStream(model string, source streams.Stream[*httpclient.StreamEvent]) streams.Stream[*llm.Response] {
	return &ampEventStream{
		source:        source,
		model:         model,
		created:       time.Now().Unix(),
		customTools:   make(map[string]struct{}),
		customBuffers: make(map[int]*ampCustomToolBuffer),
	}
}

func (s *ampEventStream) Next() bool {
	for {
		if len(s.queue) > 0 {
			s.current = s.queue[0]
			s.queue = s.queue[1:]
			return true
		}
		if !s.source.Next() {
			s.err = s.source.Err()
			return false
		}
		ev := s.source.Current()
		if ev == nil {
			continue
		}
		if err := s.handleEvent(ev); err != nil {
			s.err = err
			return false
		}
	}
}

func (s *ampEventStream) Current() *llm.Response { return s.current }
func (s *ampEventStream) Err() error             { return s.err }
func (s *ampEventStream) Close() error           { return s.source.Close() }

func (s *ampEventStream) ensureID() string {
	if s.id == "" {
		s.id = "amp-" + NewMessageID()
	}
	return s.id
}

func (s *ampEventStream) pushChunk(delta *llm.Message, finishReason *string, usage *llm.Usage) {
	if delta != nil && !s.sentRole {
		delta.Role = "assistant"
		s.sentRole = true
	}
	chunk := &llm.Response{
		ID:      s.ensureID(),
		Object:  "chat.completion.chunk",
		Created: s.created,
		Model:   s.model,
		Usage:   usage,
	}
	if delta != nil || finishReason != nil {
		chunk.Choices = []llm.Choice{{
			Index:        0,
			Delta:        delta,
			FinishReason: finishReason,
		}}
	}
	s.queue = append(s.queue, chunk)
}

func (s *ampEventStream) handleEvent(ev *httpclient.StreamEvent) error {
	switch ev.Type {
	case ampEventMeta:
		var m ampMetaPayload
		if json.Unmarshal(ev.Data, &m) == nil {
			if m.ThreadID != "" {
				s.id = m.ThreadID
			}
			if m.RequestedModel != "" {
				s.model = m.RequestedModel
			}
			if m.Created > 0 {
				s.created = m.Created
			}
			for _, name := range m.CustomToolNames {
				if name != "" {
					s.customTools[name] = struct{}{}
				}
			}
		}

	case ampEventDelta:
		var d ampDeltaPayload
		if json.Unmarshal(ev.Data, &d) != nil {
			return nil
		}
		if err := s.flushCustomTools(-1); err != nil {
			return err
		}
		delta := &llm.Message{}
		hasField := false
		if d.Text != "" {
			delta.Content = llm.MessageContent{Content: lo.ToPtr(d.Text)}
			hasField = true
		}
		if d.Thinking != "" {
			delta.ReasoningContent = lo.ToPtr(d.Thinking)
			hasField = true
		}
		if d.Signature != "" {
			delta.ReasoningSignature = lo.ToPtr(d.Signature)
			hasField = true
		}
		if hasField {
			s.pushChunk(delta, nil, nil)
		}

	case ampEventToolCall:
		var tc ampToolCallPayload
		if json.Unmarshal(ev.Data, &tc) != nil {
			return nil
		}
		if err := s.flushCustomTools(tc.Index); err != nil {
			return err
		}
		buf, trackedCustom := s.customBuffers[tc.Index]
		_, isCustomName := s.customTools[tc.Name]
		if trackedCustom || isCustomName {
			if !trackedCustom {
				buf = &ampCustomToolBuffer{
					index: tc.Index,
					id:    tc.ID,
					name:  tc.Name,
				}
				s.customBuffers[tc.Index] = buf
				s.customOrder = append(s.customOrder, tc.Index)
			} else {
				if tc.ID != "" {
					buf.id = tc.ID
				}
				if tc.Name != "" {
					buf.name = tc.Name
				}
			}
			if tc.Arguments != "" {
				buf.args.WriteString(tc.Arguments)
			}
			return nil
		}
		call := llm.ToolCall{
			Index: tc.Index,
			ID:    tc.ID,
			Type:  "function",
			Function: llm.FunctionCall{
				Name:      tc.Name,
				Arguments: tc.Arguments,
			},
		}
		s.pushChunk(&llm.Message{ToolCalls: []llm.ToolCall{call}}, nil, nil)

	case ampEventFinish:
		var f ampFinishPayload
		if json.Unmarshal(ev.Data, &f) != nil {
			return nil
		}
		if err := s.flushCustomTools(-1); err != nil {
			return err
		}
		if f.UpstreamModel != "" {
			s.model = f.UpstreamModel
		}
		reason := mapStopReason(f.StopReason)
		usage := toLLMUsage(f.Usage)
		s.pushChunk(&llm.Message{}, lo.ToPtr(reason), usage)

	case ampEventError:
		var e ampErrorPayload
		msg := "amp upstream stream error"
		if json.Unmarshal(ev.Data, &e) == nil && e.Message != "" {
			msg = e.Message
		}
		statusCode := e.StatusCode
		if statusCode == 0 {
			statusCode = 502
		}
		errType := e.ErrorType
		if errType == "" {
			errType = "upstream_error"
		}
		return &llm.ResponseError{
			StatusCode: statusCode,
			Detail: llm.ErrorDetail{
				Message: msg,
				Type:    errType,
				Code:    e.Code,
			},
		}
	}
	return nil
}

func (s *ampEventStream) flushCustomTools(exceptIndex int) error {
	for _, idx := range s.customOrder {
		if idx == exceptIndex {
			continue
		}
		buf := s.customBuffers[idx]
		if buf == nil || buf.flushed {
			continue
		}
		buf.flushed = true
		inputText, err := unwrapCustomToolInput(buf.args.String())
		if err != nil {
			return &llm.ResponseError{
				StatusCode: 502,
				Detail: llm.ErrorDetail{
					Message: err.Error(),
					Type:    "upstream_error",
					Code:    "invalid_custom_tool_input",
				},
			}
		}
		// Emit opening chunk with empty Input followed by payload chunk so
		// openai/responses inbound opens output_item.added without doubling Input.
		openCall := llm.ToolCall{
			Index: buf.index,
			ID:    buf.id,
			Type:  llm.ToolTypeResponsesCustomTool,
			ResponseCustomToolCall: &llm.ResponseCustomToolCall{
				CallID: buf.id,
				Name:   buf.name,
				Input:  "",
			},
		}
		s.pushChunk(&llm.Message{ToolCalls: []llm.ToolCall{openCall}}, nil, nil)
		if inputText != "" {
			deltaCall := llm.ToolCall{
				Index: buf.index,
				ID:    buf.id,
				Type:  llm.ToolTypeResponsesCustomTool,
				ResponseCustomToolCall: &llm.ResponseCustomToolCall{
					CallID: buf.id,
					Name:   buf.name,
					Input:  inputText,
				},
			}
			s.pushChunk(&llm.Message{ToolCalls: []llm.ToolCall{deltaCall}}, nil, nil)
		}
	}
	return nil
}
