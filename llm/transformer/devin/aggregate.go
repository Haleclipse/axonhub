// 职责: 将 Devin Connect 事件流聚合成完整的统一 llm.Response 与上游元数据，供非流式响应和执行记录落库复用。
// 关联文件:
//   llm/transformer/devin/stream.go
//   llm/transformer/devin/outbound.go
//   llm/modelname/model.go
// 注意事项:
//   复用 eventProcessor 保持与流式路径完全一致的付费方门禁、工具参数校验、JSON 检查与用量映射。
//   ResponseMeta.Completed 与 AccountingEvidence 必须按 processor.finished 显式回填，
//   否则流式持久化会把已正常完成的 Devin 流误判为 502 不完整流并跳过 UsageLog 记账。

package devin

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/samber/lo"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
)

// DevinResponseMeta captures upstream Devin protocol metadata exposed on aggregated
// execution response bodies (and read by modelname.FromResponse for non-stream audit).
type DevinResponseMeta struct {
	ModelUID           string  `json:"model_uid,omitempty"`
	CanonicalModel     string  `json:"canonical_model,omitempty"`
	InitialAPIProvider *uint64 `json:"initial_api_provider,omitempty"`
	APIProvider        *uint64 `json:"api_provider,omitempty"`
	BillingRoute       string  `json:"billing_route,omitempty"`
	PlanBilled         bool    `json:"plan_billed"`
	PlanFallback       bool    `json:"plan_fallback,omitempty"`
	PlanBilledFlag     *uint64 `json:"plan_billed_flag,omitempty"`
	StopReason         *uint64 `json:"stop_reason,omitempty"`
}

type aggregatedDevinResponse struct {
	*llm.Response
	Devin *DevinResponseMeta `json:"devin,omitempty"`
}

func billingRouteName(providerSeen bool, provider uint64) string {
	if !providerSeen {
		return ""
	}
	switch provider {
	case ProviderChatGPTPlan:
		return "chatgpt_plan"
	case ProviderDevinCredits:
		return "devin_credits"
	default:
		return fmt.Sprintf("provider_%d", provider)
	}
}

func buildDevinResponseMeta(opts streamOptions, p *eventProcessor) *DevinResponseMeta {
	if p == nil {
		return nil
	}
	if p.usage.ModelUID == "" && !p.providerSeen && p.stopReason == nil {
		return nil
	}
	meta := &DevinResponseMeta{
		ModelUID:       p.usage.ModelUID,
		CanonicalModel: CanonicalModelFromUID(p.usage.ModelUID),
		PlanBilled:     opts.planBilled,
	}
	if p.providerSeen {
		provider := p.provider
		meta.APIProvider = &provider
		if p.initialProvider != provider {
			initial := p.initialProvider
			meta.InitialAPIProvider = &initial
		}
		meta.BillingRoute = billingRouteName(true, provider)
		meta.PlanFallback = p.fallbackTriggered || (opts.planBilled && provider != ProviderChatGPTPlan)
	}
	if p.usage.PlanBilledFlag != nil {
		flag := *p.usage.PlanBilledFlag
		meta.PlanBilledFlag = &flag
	}
	if p.stopReason != nil {
		sr := *p.stopReason
		meta.StopReason = &sr
	}
	return meta
}

func marshalAggregatedResponse(resp *llm.Response, devinMeta *DevinResponseMeta) ([]byte, error) {
	if devinMeta == nil {
		return json.Marshal(resp)
	}
	return json.Marshal(aggregatedDevinResponse{
		Response: resp,
		Devin:    devinMeta,
	})
}

func aggregateEvents(opts streamOptions, events []*httpclient.StreamEvent) (*llm.Response, llm.ResponseMeta, error) {
	resp, _, meta, err := aggregateEventsWithMeta(opts, events, true)
	return resp, meta, err
}

func aggregateEventsWithMeta(opts streamOptions, events []*httpclient.StreamEvent, requireFinished bool) (*llm.Response, *DevinResponseMeta, llm.ResponseMeta, error) {
	processor := newEventProcessor(opts)

	var (
		content            strings.Builder
		reasoning          strings.Builder
		reasoningItems     []llm.ReasoningItem
		reasoningSignature *string
		toolCalls          []*llm.ToolCall
		contentParts       []llm.MessageContentPart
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
			return nil, nil, llm.ResponseMeta{}, err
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
					contentParts = append(contentParts, choice.Delta.Content.MultipleContent...)
					reasoning.WriteString(lo.FromPtr(choice.Delta.ReasoningContent))
					if choice.Delta.ReasoningSignature != nil && reasoningSignature == nil {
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

	if requireFinished && !processor.finished {
		return nil, nil, llm.ResponseMeta{}, llm.ErrStreamIncomplete
	}

	msg := &llm.Message{
		Role:               "assistant",
		Content:            llm.MessageContent{Content: lo.ToPtr(content.String())},
		ReasoningSignature: reasoningSignature,
		ReasoningItems:     reasoningItems,
	}
	if len(contentParts) > 0 {
		msg.Content = llm.MessageContent{MultipleContent: contentParts}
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

	meta := llm.ResponseMeta{
		ID:                 resp.ID,
		Usage:              usage,
		Completed:          processor.finished,
		AccountingEvidence: llm.AccountingEvidenceUnavailable,
	}
	if processor.finished && usage != nil {
		meta.AccountingEvidence = llm.AccountingEvidenceExplicitFinal
	}

	return resp, buildDevinResponseMeta(opts, processor), meta, nil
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
			if target.ResponseCustomToolCall == nil {
				call := *d.ResponseCustomToolCall
				target.ResponseCustomToolCall = &call
			} else {
				target.ResponseCustomToolCall.Input += d.ResponseCustomToolCall.Input
			}
		}
	}
	return dst
}
