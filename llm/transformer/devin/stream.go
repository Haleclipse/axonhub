// 职责: 将 Connect 解码后的 JSON 事件流转换为统一 llm.Response 增量，并执行 api_provider=87 严格防回落门禁。
// 关联文件:
//   llm/transformer/devin/decoder.go
//   llm/transformer/devin/custom_input.go
//   llm/transformer/devin/codex_items.go
//   llm/transformer/devin/aggregate.go
//   llm/transformer/devin/errors.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   对 gpt-* 计费模型，在收到首条 api_provider 之前必须暂存所有输出块；
//   必须检查流中每一帧的 api_provider（不仅是首帧）：Devin 可能首帧乐观上报 87，ChatGPT 触顶后改用 Devin 额度跑完并在后续/尾帧上报 66。
//   strict 模式下若发现 api_provider != 87 且未向客户端吐字，立即中断返回 FallbackError（503）并暂停账号；若已吐字则立即触发 onFallback 暂停账号止损，并按最终 api_provider 记账。
//   Devin 输出 token 已包含思考 token，reasoning_tokens 保持 0。
//   结束帧未到达或损坏必须报错，避免把截断的回复当成成功。
//   custom tool 也必须边收边发（先发空 input 开项，再发增量）：攒到结束才发会让首字时间等于总耗时，经 Cloudflare 时容易 524。

package devin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/streams"
)

const maxToolCallsPerReply = 128

// FallbackMode controls behavior when Devin bills a gpt-* request to Devin credits instead of ChatGPT plan.
type FallbackMode string

const (
	FallbackModeStrict  FallbackMode = "strict"
	FallbackModeLenient FallbackMode = "lenient"
)

// FallbackEvent describes a detected fallback (api_provider != 87) reported via hook.
type FallbackEvent struct {
	InitialAPIProvider uint64
	APIProvider        uint64
	Aborted            bool
	Cooldown           time.Duration
}

// ReplyEvent reports completion metrics for a Devin reply (provider & token usage).
type ReplyEvent struct {
	Model            string
	PlanBilled       bool
	ProviderSeen     bool
	APIProvider      uint64
	InputTokens      uint64
	CacheReadTokens  uint64
	CacheWriteTokens uint64
	OutputTokens     uint64
}

type streamOptions struct {
	model        string
	accountKey   string
	strict       bool
	planBilled   bool
	cooldown     time.Duration
	jsonOutput   bool
	jsonCheck    *JSONCheck
	compaction   bool
	routes       map[string]ToolRouteKV
	requestBytes int
	onFallback     func(FallbackEvent)
	onTokenCheck   func(ClassifiedError)
	onAccountPause func(ClassifiedError)
	onReply        func(ReplyEvent)
}

type liveToolCall struct {
	id         string
	name       string
	args       strings.Builder
	invalid    bool
	emitted    int
	sentAny    bool
	custom     bool
	customWrap *customInputStream
	index      int
	opened     bool
}

type eventProcessor struct {
	opts    streamOptions
	id      string
	created int64

	providerSeen      bool
	initialProvider   uint64
	provider          uint64
	fallbackTriggered bool
	contentSent       bool
	buffered          []*llm.Response

	pendingUTF8         []byte
	pendingThinkingUTF8 []byte
	thinking            []byte
	signature           []byte
	signatureType       string
	heldText            strings.Builder

	calls         []*liveToolCall
	activeCall    int
	callsOverflow bool

	usage      UsageRecord
	stopReason *uint64
	finished   bool
	roleSent   bool
	hasOutput  bool
}

func newEventProcessor(opts streamOptions) *eventProcessor {
	if opts.routes == nil {
		opts.routes = make(map[string]ToolRouteKV)
	}
	if opts.cooldown <= 0 {
		opts.cooldown = DefaultFallbackCooldown
	}
	return &eventProcessor{
		opts:       opts,
		id:         "devin-" + uuid.NewString(),
		created:    time.Now().Unix(),
		activeCall: -1,
	}
}

func (p *eventProcessor) processEvent(ev *httpclient.StreamEvent) ([]*llm.Response, error) {
	if ev == nil {
		return nil, nil
	}

	switch ev.Type {
	case eventTypeError:
		var e streamErrorEvent
		_ = json.Unmarshal(ev.Data, &e)
		return nil, &llm.ResponseError{
			StatusCode: http.StatusBadGateway,
			Detail: llm.ErrorDetail{
				Message: ClientMessage(e.Message),
				Type:    string(FailureProtocol),
				Code:    e.Code,
			},
		}

	case eventTypeEndStream:
		var endErr endStreamError
		if err := json.Unmarshal(ev.Data, &endErr); err == nil && endErr.Code != "" {
			classified := Classify(endErr.Code, endErr.Message, p.opts.requestBytes, 0)
			if classified.TokenSuspect {
				return nil, &tokenSuspectError{classified: classified}
			}
			if classified.Pause != nil && p.opts.onAccountPause != nil {
				p.opts.onAccountPause(classified)
			}
			return nil, classified.ToResponseError()
		}
		return p.complete()

	case eventTypeFrame:
		var frame ChatFrame
		if err := json.Unmarshal(ev.Data, &frame); err != nil {
			return nil, &llm.ResponseError{
				StatusCode: http.StatusBadGateway,
				Detail: llm.ErrorDetail{
					Message: "upstream returned an invalid frame",
					Type:    string(FailureProtocol),
				},
			}
		}
		return p.handleFrame(frame)

	default:
		return nil, nil
	}
}

// tokenSuspectError wraps a 401/unauthenticated error so devinExecutor can verify via GetUserStatus.
type tokenSuspectError struct {
	classified ClassifiedError
}

func (e *tokenSuspectError) Error() string {
	return e.classified.Message
}

func (p *eventProcessor) handleFrame(frame ChatFrame) ([]*llm.Response, error) {
	var out []*llm.Response

	for _, rec := range frame.Usage {
		if rec.APIProvider != nil && *rec.APIProvider != 0 {
			if !p.providerSeen {
				p.providerSeen = true
				p.initialProvider = *rec.APIProvider
			}
			p.provider = *rec.APIProvider
			if p.opts.planBilled && p.provider != ProviderChatGPTPlan {
				abort := p.opts.strict && !p.contentSent
				if !p.fallbackTriggered {
					p.fallbackTriggered = true
					if p.opts.onFallback != nil {
						p.opts.onFallback(FallbackEvent{
							InitialAPIProvider: p.initialProvider,
							APIProvider:        p.provider,
							Aborted:            abort,
							Cooldown:           p.opts.cooldown,
						})
					}
				}
				if abort {
					p.finished = true
					p.buffered = nil
					return nil, &FallbackError{
						APIProvider: p.provider,
						Cooldown:    p.opts.cooldown,
						Message: fmt.Sprintf(
							"The upstream account's ChatGPT plan is unavailable (api_provider=%d). The reply was stopped and the account is paused for %d minutes.",
							p.provider, int(p.opts.cooldown/time.Minute),
						),
					}
				}
			}
			// Gate passed (or lenient / already emitted): flush any buffered chunks.
			if len(p.buffered) > 0 {
				out = append(out, p.buffered...)
				p.buffered = nil
				p.contentSent = true
			}
		}
		mergeUsageRecord(&p.usage, rec)
	}

	if len(frame.Thinking) > 0 {
		p.thinking = append(p.thinking, frame.Thinking...)
		delta := takeValidUTF8(&p.pendingThinkingUTF8, frame.Thinking)
		if delta != "" {
			p.hasOutput = true
			out = p.emitOrBuffer(out, p.chunk(&llm.Message{ReasoningContent: &delta}))
		}
	}

	if len(frame.Text) > 0 {
		delta := takeValidUTF8(&p.pendingUTF8, frame.Text)
		if delta != "" {
			p.hasOutput = true
			if p.opts.jsonOutput || p.opts.compaction {
				p.heldText.WriteString(delta)
			} else {
				out = p.emitOrBuffer(out, p.chunk(&llm.Message{Content: llm.MessageContent{Content: &delta}}))
			}
		}
	}

	if len(frame.Signature) > 0 {
		p.signature = append(p.signature, frame.Signature...)
	}
	if frame.SignatureType != "" {
		p.signatureType = frame.SignatureType
	}
	if frame.StopReason != nil {
		v := *frame.StopReason
		p.stopReason = &v
	}

	for _, tc := range frame.ToolCalls {
		p.addToolCallDelta(tc)
	}
	// A compaction reply is only a summary; tool_choice is none, so drop stray calls.
	if len(frame.ToolCalls) > 0 && !p.opts.compaction {
		out = p.streamToolCalls(out)
	}

	return out, nil
}

func (p *eventProcessor) emitOrBuffer(out []*llm.Response, chunk *llm.Response) []*llm.Response {
	if chunk == nil {
		return out
	}
	if p.opts.planBilled && p.opts.strict && !p.providerSeen {
		p.buffered = append(p.buffered, chunk)
		return out
	}
	p.contentSent = true
	return append(out, chunk)
}

func (p *eventProcessor) addToolCallDelta(delta ToolCallDelta) {
	chunk := delta.Arguments
	invalid := false
	if chunk == "" && delta.InvalidJSON != "" {
		chunk = delta.InvalidJSON
		invalid = true
	}

	slot := -1
	if delta.ID == "" {
		if !p.callsOverflow {
			if p.activeCall >= 0 && p.activeCall < len(p.calls) {
				slot = p.activeCall
			} else if len(p.calls) > 0 {
				slot = len(p.calls) - 1
			}
		}
	} else {
		for i, c := range p.calls {
			if c.id == delta.ID {
				slot = i
				break
			}
		}
		if slot < 0 && len(p.calls) > 0 && p.calls[len(p.calls)-1].id == "" {
			slot = len(p.calls) - 1
		}
	}

	if slot >= 0 {
		c := p.calls[slot]
		if c.id == "" {
			c.id = delta.ID
		}
		if c.name == "" {
			c.name = delta.Name
		}
		c.args.WriteString(chunk)
		c.invalid = c.invalid || invalid
		p.activeCall = slot
		return
	}
	if delta.ID == "" && p.callsOverflow {
		return
	}
	if len(p.calls) < maxToolCallsPerReply {
		p.calls = append(p.calls, &liveToolCall{
			id:      delta.ID,
			name:    delta.Name,
			invalid: invalid,
			index:   len(p.calls),
		})
		p.calls[len(p.calls)-1].args.WriteString(chunk)
		p.activeCall = len(p.calls) - 1
		return
	}
	p.callsOverflow = true
	p.activeCall = -1
}

func (p *eventProcessor) streamToolCalls(out []*llm.Response) []*llm.Response {
	for i, call := range p.calls {
		if call.name == "" {
			break
		}
		route, ok := p.opts.routes[call.name]
		if !ok {
			route = ToolRouteKV{WireName: call.name, Name: call.name}
		} else if route.Name == "" {
			route.Name = call.name
		}
		if !call.opened {
			// In JSON mode, flush any commentary text collected before the first tool call.
			if p.opts.jsonOutput && p.heldText.Len() > 0 {
				held := p.heldText.String()
				p.heldText.Reset()
				out = p.emitOrBuffer(out, p.chunk(&llm.Message{Content: llm.MessageContent{Content: &held}}))
			}
			call.opened = true
			call.custom = route.Custom
			if call.custom {
				call.customWrap = &customInputStream{}
			}
			callID := call.id
			if callID == "" {
				callID = fmt.Sprintf("call_%s_%d", p.id[6:14], i)
				call.id = callID
			}
			p.hasOutput = true
			if call.custom {
				// Open the call right away with an empty input: this is the first output the
				// client sees, and it lets the pipeline commit the attempt and send headers.
				out = p.emitOrBuffer(out, p.customToolChunk(call, route.Name, ""))
			} else {
				flatName := route.Name
				if route.Namespace != "" && !strings.HasPrefix(flatName, route.Namespace+"__") {
					flatName = route.Namespace + "__" + flatName
				}
				out = p.emitOrBuffer(out, p.chunk(&llm.Message{
					ToolCalls: []llm.ToolCall{{
						Index: call.index,
						ID:    callID,
						Type:  llm.ToolTypeFunction,
						Function: llm.FunctionCall{
							Name:      flatName,
							Namespace: route.Namespace,
						},
					}},
				}))
			}
		}
		if call.custom {
			if fresh := call.customWrap.feed(call.args.String()); fresh != "" {
				out = p.emitOrBuffer(out, p.customToolChunk(call, route.Name, fresh))
			}
			continue
		}
		fullArgs := call.args.String()
		if len(fullArgs) <= call.emitted {
			continue
		}
		fresh := fullArgs[call.emitted:]
		call.emitted = len(fullArgs)
		if !call.sentAny {
			fresh = strings.TrimLeftFunc(fresh, unicode.IsSpace)
		}
		if fresh != "" {
			call.sentAny = true
			out = p.emitOrBuffer(out, p.chunk(&llm.Message{
				ToolCalls: []llm.ToolCall{{
					Index:    call.index,
					ID:       call.id,
					Type:     llm.ToolTypeFunction,
					Function: llm.FunctionCall{Arguments: fresh},
				}},
			}))
		}
	}
	return out
}

func (p *eventProcessor) complete() ([]*llm.Response, error) {
	p.finished = true
	var out []*llm.Response

	// Flush any remaining buffered output if strict gate never saw api_provider.
	if len(p.buffered) > 0 {
		out = append(out, p.buffered...)
		p.buffered = nil
		p.contentSent = true
	}

	if len(p.pendingThinkingUTF8) > 0 {
		rest := string(p.pendingThinkingUTF8)
		p.pendingThinkingUTF8 = nil
		p.hasOutput = true
		out = append(out, p.chunk(&llm.Message{ReasoningContent: &rest}))
	}
	if len(p.pendingUTF8) > 0 {
		rest := string(p.pendingUTF8)
		p.pendingUTF8 = nil
		p.hasOutput = true
		if p.opts.jsonOutput || p.opts.compaction {
			p.heldText.WriteString(rest)
		} else {
			out = append(out, p.chunk(&llm.Message{Content: llm.MessageContent{Content: &rest}}))
		}
	}

	if p.opts.compaction {
		return p.completeCompaction(out)
	}

	truncated := p.stopReason != nil && (*p.stopReason == 1 || *p.stopReason == 3 || *p.stopReason == 11)

	if p.opts.jsonOutput {
		held := p.heldText.String()
		p.heldText.Reset()
		hasNamedCalls := false
		for _, c := range p.calls {
			if c.name != "" {
				hasNamedCalls = true
				break
			}
		}
		if hasNamedCalls || truncated {
			if held != "" {
				out = append(out, p.chunk(&llm.Message{Content: llm.MessageContent{Content: &held}}))
			}
		} else {
			answer, err := validateJSONAnswer(held, p.opts.jsonCheck)
			if err != nil {
				return nil, &llm.ResponseError{
					StatusCode: http.StatusBadGateway,
					Detail: llm.ErrorDetail{
						Message: "upstream reply does not satisfy the requested JSON format: " + err.Error(),
						Type:    string(FailureProtocol),
					},
				}
			}
			out = append(out, p.chunk(&llm.Message{Content: llm.MessageContent{Content: &answer}}))
		}
	}

	if p.callsOverflow {
		return nil, &llm.ResponseError{
			StatusCode: http.StatusBadGateway,
			Detail: llm.ErrorDetail{
				Message: fmt.Sprintf("upstream returned more than %d tool calls in one reply", maxToolCallsPerReply),
				Type:    string(FailureProtocol),
			},
		}
	}

	// streamToolCalls waits at a call without a name to keep the order. A name that never came
	// must not swallow the calls after it.
	if slices.ContainsFunc(p.calls, func(c *liveToolCall) bool { return c.name == "" }) {
		p.calls = slices.DeleteFunc(p.calls, func(c *liveToolCall) bool { return c.name == "" })
		for i, c := range p.calls {
			c.index = i // only calls that were not opened yet can move
		}
		out = p.streamToolCalls(out)
		out = append(out, p.buffered...)
		p.buffered = nil
	}

	hasValidCalls := false
	for _, c := range p.calls {
		if c.name == "" {
			continue
		}
		rawArgs := strings.TrimSpace(c.args.String())
		if truncated && !c.custom && !isJSONObject(rawArgs) && !c.opened {
			continue
		}
		if !truncated && !c.custom && rawArgs != "" && !isJSONObject(rawArgs) {
			return nil, &llm.ResponseError{
				StatusCode: http.StatusBadGateway,
				Detail: llm.ErrorDetail{
					Message: fmt.Sprintf("upstream returned invalid JSON arguments for tool %s", c.name),
					Type:    string(FailureProtocol),
				},
			}
		}
		hasValidCalls = true
		if !c.custom && !c.sentAny && rawArgs == "" {
			c.sentAny = true
			out = append(out, p.chunk(&llm.Message{
				ToolCalls: []llm.ToolCall{{
					Index:    c.index,
					ID:       c.id,
					Type:     llm.ToolTypeFunction,
					Function: llm.FunctionCall{Arguments: "{}"},
				}},
			}))
		}
		if c.custom {
			route := p.opts.routes[c.name]
			if route.Name == "" {
				route = ToolRouteKV{WireName: c.name, Name: c.name, Custom: true}
			}
			rest, ok := c.customWrap.finish(c.args.String(), truncated)
			if !ok {
				return nil, &llm.ResponseError{
					StatusCode: http.StatusBadGateway,
					Detail: llm.ErrorDetail{
						Message: fmt.Sprintf("upstream returned malformed input for tool %s", c.name),
						Type:    string(FailureProtocol),
					},
				}
			}
			if rest != "" {
				out = append(out, p.customToolChunk(c, route.Name, rest))
			}
		}
	}

	hasReasoning := len(p.thinking) > 0 || len(p.signature) > 0
	if !p.hasOutput && !hasValidCalls && !hasReasoning && !truncated {
		return nil, &llm.ResponseError{
			StatusCode: http.StatusBadGateway,
			Detail: llm.ErrorDetail{
				Message: "upstream returned an empty reply",
				Type:    string(FailureUnavailable),
			},
		}
	}

	// Emit reasoning continuation item(s) if thinking or signature was returned.
	var finalMsg llm.Message
	if hasReasoning {
		enc := EncodeReasoning(ReasoningPayload{
			Thinking:      string(p.thinking),
			Signature:     p.signature,
			SignatureType: p.signatureType,
			Origin:        reasoningOrigin(p.opts.accountKey, p.opts.model),
		})
		parts := SplitReasoning(enc, p.id[6:14], reasoningPartBytes)
		items := make([]llm.ReasoningItem, len(parts))
		for i, part := range parts {
			itemID := "rs_" + p.id[6:14]
			if i > 0 {
				itemID = fmt.Sprintf("rs_%s_%d", p.id[6:14], i+1)
			}
			content := ""
			if i == 0 {
				content = string(p.thinking)
			}
			items[i] = llm.ReasoningItem{
				ID:        itemID,
				Content:   content,
				Signature: part,
			}
		}
		if len(parts) == 1 {
			finalMsg.ReasoningSignature = &parts[0]
			finalMsg.ReasoningItems = items
		} else {
			// Emit each split reasoning part as its own keyed delta so OpenAI Responses
			// streaming preserves every encrypted_content part in order.
			for i := 0; i < len(parts)-1; i++ {
				part := parts[i]
				out = append(out, p.chunk(&llm.Message{
					ID:                 items[i].ID,
					ReasoningSignature: &part,
					ReasoningItems:     []llm.ReasoningItem{items[i]},
				}))
			}
			lastIdx := len(parts) - 1
			lastPart := parts[lastIdx]
			finalMsg.ID = items[lastIdx].ID
			finalMsg.ReasoningSignature = &lastPart
			finalMsg.ReasoningItems = []llm.ReasoningItem{items[lastIdx]}
		}
	}

	finishReason := "stop"
	switch {
	case p.stopReason != nil && (*p.stopReason == 1 || *p.stopReason == 3):
		finishReason = "length"
	case p.stopReason != nil && *p.stopReason == 11:
		finishReason = "content_filter"
	case hasValidCalls:
		finishReason = "tool_calls"
	}
	return p.finishReply(out, &finalMsg, finishReason), nil
}

// completeCompaction wraps the held summary in the single compaction item Codex expects.
func (p *eventProcessor) completeCompaction(out []*llm.Response) ([]*llm.Response, error) {
	summary := strings.TrimSpace(p.heldText.String())
	p.heldText.Reset()
	if summary == "" {
		return nil, &llm.ResponseError{
			StatusCode: http.StatusBadGateway,
			Detail: llm.ErrorDetail{
				Message: "upstream returned an empty compaction summary",
				Type:    string(FailureUnavailable),
			},
		}
	}
	out = append(out, p.chunk(&llm.Message{Content: llm.MessageContent{
		MultipleContent: []llm.MessageContentPart{{
			Type: "compaction",
			Compact: &llm.CompactContent{
				ID:               "cmp_" + p.id[6:14],
				EncryptedContent: EncodeCompaction(summary),
			},
		}},
	}}))
	return p.finishReply(out, &llm.Message{}, "stop"), nil
}

// finishReply appends the terminal chunk with usage and reports the finished reply.
func (p *eventProcessor) finishReply(out []*llm.Response, finalMsg *llm.Message, finishReason string) []*llm.Response {
	resp := p.chunk(finalMsg)
	resp.Choices[0].FinishReason = &finishReason
	resp.Usage = convertDevinUsage(p.usage)
	out = append(out, resp)

	if p.opts.onReply != nil {
		ev := ReplyEvent{
			Model:        p.opts.model,
			PlanBilled:   p.opts.planBilled,
			ProviderSeen: p.providerSeen,
			APIProvider:  p.provider,
		}
		if p.usage.InputTokens != nil {
			ev.InputTokens = *p.usage.InputTokens
		}
		if p.usage.CacheReadTokens != nil {
			ev.CacheReadTokens = *p.usage.CacheReadTokens
		}
		if p.usage.CacheWriteTokens != nil {
			ev.CacheWriteTokens = *p.usage.CacheWriteTokens
		}
		if p.usage.OutputTokens != nil {
			ev.OutputTokens = *p.usage.OutputTokens
		}
		p.opts.onReply(ev)
	}

	return out
}

// customToolChunk builds one streamed piece of a custom tool call. The first piece has an
// empty input and opens the call; consumers append the input of every later piece.
func (p *eventProcessor) customToolChunk(call *liveToolCall, name, input string) *llm.Response {
	return p.chunk(&llm.Message{
		ToolCalls: []llm.ToolCall{{
			Index: call.index,
			ID:    call.id,
			Type:  llm.ToolTypeResponsesCustomTool,
			ResponseCustomToolCall: &llm.ResponseCustomToolCall{
				CallID: call.id,
				Name:   name,
				Input:  input,
			},
		}},
	})
}

func (p *eventProcessor) chunk(delta *llm.Message) *llm.Response {
	if delta == nil {
		delta = &llm.Message{}
	}
	if !p.roleSent {
		delta.Role = "assistant"
		p.roleSent = true
	}
	model := p.opts.model
	return &llm.Response{
		ID:      p.id,
		Object:  "chat.completion.chunk",
		Created: p.created,
		Model:   model,
		Choices: []llm.Choice{{
			Index: 0,
			Delta: delta,
		}},
	}
}

func mergeUsageRecord(dst *UsageRecord, src UsageRecord) {
	if src.APIProvider != nil {
		v := *src.APIProvider
		dst.APIProvider = &v
	}
	if src.InputTokens != nil {
		v := *src.InputTokens
		dst.InputTokens = &v
	}
	if src.OutputTokens != nil {
		v := *src.OutputTokens
		dst.OutputTokens = &v
	}
	if src.CacheWriteTokens != nil {
		v := *src.CacheWriteTokens
		dst.CacheWriteTokens = &v
	}
	if src.CacheReadTokens != nil {
		v := *src.CacheReadTokens
		dst.CacheReadTokens = &v
	}
	if src.ModelUID != "" {
		dst.ModelUID = src.ModelUID
	}
	if src.PlanBilledFlag != nil {
		v := *src.PlanBilledFlag
		dst.PlanBilledFlag = &v
	} else if src.APIProvider != nil && *src.APIProvider != ProviderChatGPTPlan {
		dst.PlanBilledFlag = nil
	}
}

func convertDevinUsage(u UsageRecord) *llm.Usage {
	if u.InputTokens == nil && u.OutputTokens == nil && u.CacheReadTokens == nil && u.CacheWriteTokens == nil {
		return nil
	}
	var in, out, cacheRead, cacheWrite int64
	if u.InputTokens != nil {
		in = int64(*u.InputTokens)
	}
	if u.OutputTokens != nil {
		out = int64(*u.OutputTokens)
	}
	if u.CacheReadTokens != nil {
		cacheRead = int64(*u.CacheReadTokens)
	}
	if u.CacheWriteTokens != nil {
		cacheWrite = int64(*u.CacheWriteTokens)
	}
	totalPrompt := in + cacheRead + cacheWrite
	usage := &llm.Usage{
		PromptTokens:     totalPrompt,
		CompletionTokens: out,
		TotalTokens:      totalPrompt + out,
	}
	if cacheRead > 0 || cacheWrite > 0 {
		usage.PromptTokensDetails = &llm.PromptTokensDetails{
			CachedTokens:      cacheRead,
			WriteCachedTokens: cacheWrite,
		}
	}
	return usage
}

func takeValidUTF8(pending *[]byte, chunk []byte) string {
	*pending = append(*pending, chunk...)
	if utf8.Valid(*pending) {
		s := string(*pending)
		*pending = (*pending)[:0]
		return s
	}
	var out strings.Builder
	buf := *pending
	for len(buf) > 0 {
		if utf8.FullRune(buf) {
			r, size := utf8.DecodeRune(buf)
			out.WriteRune(r)
			buf = buf[size:]
			continue
		}
		break
	}
	*pending = append((*pending)[:0], buf...)
	return out.String()
}

func unwrapCustomInput(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" {
		return ""
	}
	var parsed any
	if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
		switch v := parsed.(type) {
		case map[string]any:
			if val, exists := v["input"]; exists {
				if s, ok := val.(string); ok {
					return s
				}
				if encoded, err := json.Marshal(val); err == nil {
					return string(encoded)
				}
			}
		case string:
			return v
		}
	}
	return raw
}

func cleanJSONOutput(text string) string {
	trimmed := strings.TrimSpace(text)
	unfenced := trimmed
	if strings.HasPrefix(trimmed, "```") {
		if _, body, ok := strings.Cut(trimmed, "\n"); ok {
			body = strings.TrimRight(body, " \t\r\n")
			if strings.HasSuffix(body, "```") {
				unfenced = strings.TrimSpace(strings.TrimSuffix(body, "```"))
			}
		}
	}
	if json.Valid([]byte(unfenced)) {
		return unfenced
	}
	type candidate struct {
		start int
		slice string
	}
	var cands []candidate
	for _, pair := range [][2]byte{{'{', '}'}, {'[', ']'}} {
		start := strings.IndexByte(unfenced, pair[0])
		end := strings.LastIndexByte(unfenced, pair[1])
		if start >= 0 && end > start {
			cands = append(cands, candidate{start: start, slice: unfenced[start : end+1]})
		}
	}
	if len(cands) == 2 && cands[1].start < cands[0].start {
		cands[0], cands[1] = cands[1], cands[0]
	}
	for _, c := range cands {
		if json.Valid([]byte(c.slice)) {
			return c.slice
		}
	}
	return unfenced
}

func validateJSONAnswer(text string, check *JSONCheck) (string, error) {
	cleaned := cleanJSONOutput(text)
	if strings.TrimSpace(cleaned) == "" {
		return "", fmt.Errorf("the reply is empty")
	}
	var val any
	if err := json.Unmarshal([]byte(cleaned), &val); err != nil {
		return "", fmt.Errorf("the reply is not valid JSON")
	}
	if check != nil {
		obj, isObj := val.(map[string]any)
		_, isArr := val.([]any)
		if check.Object && !isObj {
			return "", fmt.Errorf("the top-level value is not a JSON object")
		}
		if check.Array && !isArr {
			return "", fmt.Errorf("the top-level value is not a JSON array")
		}
		if isObj {
			for _, key := range check.Required {
				if _, ok := obj[key]; !ok {
					return "", fmt.Errorf("the required field `%s` is missing", key)
				}
			}
		}
	}
	return cleaned, nil
}

// transformEventStream converts a decoded Connect stream into a unified llm.Response stream.
func transformEventStream(opts streamOptions, src streams.Stream[*httpclient.StreamEvent]) streams.Stream[*llm.Response] {
	return &devinResponseStream{
		src:       src,
		processor: newEventProcessor(opts),
	}
}

type devinResponseStream struct {
	src       streams.Stream[*httpclient.StreamEvent]
	processor *eventProcessor
	queue     []*llm.Response
	current   *llm.Response
	err       error
	closed    bool
}

func (s *devinResponseStream) Next() bool {
	if s.err != nil || s.closed {
		return false
	}
	for {
		if len(s.queue) > 0 {
			s.current = s.queue[0]
			s.queue = s.queue[1:]
			return true
		}
		if s.processor.finished {
			s.queue = append(s.queue, llm.DoneResponse)
			s.closed = true
			continue
		}
		if !s.src.Next() {
			if err := s.src.Err(); err != nil {
				s.err = err
				return false
			}
			if !s.processor.finished {
				s.err = llm.ErrStreamIncomplete
				return false
			}
			return false
		}
		ev := s.src.Current()
		chunks, err := s.processor.processEvent(ev)
		if err != nil {
			if fbErr, ok := err.(*FallbackError); ok {
				s.err = fbErr.ToResponseError()
				return false
			}
			if tsErr, ok := err.(*tokenSuspectError); ok {
				if s.processor.opts.onTokenCheck != nil {
					s.processor.opts.onTokenCheck(tsErr.classified)
				}
				s.err = tsErr.classified.ToResponseError()
				return false
			}
			s.err = err
			return false
		}
		s.queue = append(s.queue, chunks...)
	}
}

func (s *devinResponseStream) Current() *llm.Response {
	return s.current
}

func (s *devinResponseStream) Err() error {
	return s.err
}

func (s *devinResponseStream) Close() error {
	s.closed = true
	if s.src != nil {
		return s.src.Close()
	}
	return nil
}
