// 职责: 将 Devin Connect 事件流聚合成完整的非流式统一 llm.Response。
// 关联文件:
//   llm/transformer/devin/stream.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   复用 eventProcessor 保持与流式路径完全一致的付费方门禁、工具参数校验、JSON 检查与用量映射。

package devin

import (
	"strings"

	"github.com/samber/lo"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
)

func aggregateEvents(opts streamOptions, events []*httpclient.StreamEvent) (*llm.Response, llm.ResponseMeta, error) {
	processor := newEventProcessor(opts)

	var (
		content            strings.Builder
		reasoning          strings.Builder
		reasoningItems     []llm.ReasoningItem
		reasoningSignature *string
		toolCalls          []*llm.ToolCall
		finishReason       *string
		usage              *llm.Usage
		model              = opts.model
	)

	for _, ev := range events {
		if ev == nil {
			continue
		}
		chunks, err := processor.processEvent(ev)
		if err != nil {
			return nil, llm.ResponseMeta{}, err
		}
		for _, chunk := range chunks {
			if chunk == nil {
				continue
			}
			if chunk.Model != "" {
				model = chunk.Model
			}
			if chunk.Usage != nil {
				usage = chunk.Usage
			}
			for _, choice := range chunk.Choices {
				if choice.Delta != nil {
					content.WriteString(lo.FromPtr(choice.Delta.Content.Content))
					reasoning.WriteString(lo.FromPtr(choice.Delta.ReasoningContent))
					if choice.Delta.ReasoningSignature != nil {
						reasoningSignature = choice.Delta.ReasoningSignature
					}
					if len(choice.Delta.ReasoningItems) > 0 {
						reasoningItems = append(reasoningItems, choice.Delta.ReasoningItems...)
					}
					toolCalls = mergeAggregatedToolCalls(toolCalls, choice.Delta.ToolCalls)
				}
				if choice.FinishReason != nil {
					finishReason = choice.FinishReason
				}
			}
		}
		if processor.finished {
			break
		}
	}

	if !processor.finished {
		return nil, llm.ResponseMeta{}, llm.ErrStreamIncomplete
	}

	msg := &llm.Message{
		Role:               "assistant",
		Content:            llm.MessageContent{Content: lo.ToPtr(content.String())},
		ReasoningSignature: reasoningSignature,
		ReasoningItems:     reasoningItems,
	}
	if reasoning.Len() > 0 {
		msg.ReasoningContent = lo.ToPtr(reasoning.String())
	}
	for _, tc := range toolCalls {
		msg.ToolCalls = append(msg.ToolCalls, *tc)
	}

	resp := &llm.Response{
		ID:      processor.id,
		Object:  "chat.completion",
		Created: processor.created,
		Model:   model,
		Usage:   usage,
		Choices: []llm.Choice{{
			Index:        0,
			Message:      msg,
			FinishReason: finishReason,
		}},
	}
	return resp, llm.ResponseMeta{ID: resp.ID, Usage: usage}, nil
}

func mergeAggregatedToolCalls(dst []*llm.ToolCall, deltas []llm.ToolCall) []*llm.ToolCall {
	for _, d := range deltas {
		for len(dst) <= d.Index {
			dst = append(dst, &llm.ToolCall{Index: len(dst)})
		}
		target := dst[d.Index]
		if d.ID != "" {
			target.ID = d.ID
		}
		if d.Type != "" {
			target.Type = d.Type
		}
		if d.Function.Name != "" {
			target.Function.Name = d.Function.Name
		}
		if d.Function.Namespace != "" {
			target.Function.Namespace = d.Function.Namespace
		}
		if d.Function.Arguments != "" {
			target.Function.Arguments += d.Function.Arguments
		}
		if d.ResponseCustomToolCall != nil {
			target.ResponseCustomToolCall = d.ResponseCustomToolCall
		}
	}
	return dst
}
