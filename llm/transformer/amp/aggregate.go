// 职责: 将 Amp 事件流聚合成完整的 llm.Response 与 AmpResponseMeta（会话 ID/链接、目录/主机名、费用路由与上下文分析），供执行记录与非流式响应复用。
// 关联文件:
//   llm/transformer/amp/stream.go
//   llm/transformer/amp/outbound.go
//   llm/modelname/model.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   ResponseMeta.Completed 与 AccountingEvidence 必须按 amp.finish/amp.done 显式回填，
//   确保流式执行记录完整落库并正确计入 UsageLog。
//   聚合 JSON 携带顶级 "amp" 字段仅供 AxonHub 执行记录展示，下游 TransformResponse 会自动忽略。

package amp

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/samber/lo"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
)

// AmpResponseMeta captures Amp thread metadata, routing/cost audit info, and optional context analysis
// attached under "amp" on aggregated RequestExecution.response_body.
type AmpResponseMeta struct {
	ThreadID         string                 `json:"thread_id,omitempty"`
	ThreadURL        string                 `json:"thread_url,omitempty"`
	CostBreakdownURL string                 `json:"cost_breakdown_url,omitempty"`
	MessageID        string                 `json:"message_id,omitempty"`
	SessionMode      string                 `json:"session_mode,omitempty"`
	Hostname         string                 `json:"hostname,omitempty"`
	WorkingDirectory string                 `json:"working_directory,omitempty"`
	ProjectDisplay   string                 `json:"project_display,omitempty"`
	Model            string                 `json:"model,omitempty"`
	RawUpstreamModel string                 `json:"raw_upstream_model,omitempty"`
	BillingRoute     string                 `json:"billing_route,omitempty"`
	PaidCreditsUsed  bool                   `json:"paid_credits_used,omitempty"`
	ModelRouting     []ModelRoutingEntry    `json:"model_routing,omitempty"`
	CostInfo         *ThreadDisplayCostInfo `json:"cost_info,omitempty"`
	ContextAnalysis  *ContextAnalysis       `json:"context_analysis,omitempty"`
}

type aggregatedAmpResponse struct {
	*llm.Response
	Amp *AmpResponseMeta `json:"amp,omitempty"`
}

func marshalAggregatedResponse(resp *llm.Response, ampMeta *AmpResponseMeta) ([]byte, error) {
	if ampMeta == nil {
		return json.Marshal(resp)
	}
	return json.Marshal(aggregatedAmpResponse{
		Response: resp,
		Amp:      ampMeta,
	})
}

func aggregateEventsWithMeta(defaultModel string, events []*httpclient.StreamEvent, requireFinished bool) (*llm.Response, *AmpResponseMeta, llm.ResponseMeta, error) {
	var (
		id              string
		created         = time.Now().Unix()
		model           = defaultModel
		content         strings.Builder
		thinking        strings.Builder
		signature       *string
		toolCalls       []*llm.ToolCall
		finishReason    *string
		usage           *llm.Usage
		finished        bool
		ampMeta         *AmpResponseMeta
		customTools     = make(map[string]struct{})
		streamErr       error
	)

	ensureMeta := func() *AmpResponseMeta {
		if ampMeta == nil {
			ampMeta = &AmpResponseMeta{}
		}
		return ampMeta
	}

	for _, ev := range events {
		if ev == nil {
			continue
		}
		switch ev.Type {
		case ampEventMeta:
			var m ampMetaPayload
			if json.Unmarshal(ev.Data, &m) == nil {
				if m.ThreadID != "" {
					id = m.ThreadID
				}
				if m.Created > 0 {
					created = m.Created
				}
				if m.RequestedModel != "" {
					model = m.RequestedModel
				}
				meta := ensureMeta()
				meta.ThreadID = m.ThreadID
				meta.ThreadURL = m.ThreadURL
				meta.CostBreakdownURL = m.CostBreakdownURL
				meta.SessionMode = m.SessionMode
				meta.Hostname = m.Hostname
				meta.WorkingDirectory = m.WorkingDirectory
				meta.ProjectDisplay = m.ProjectDisplay
				for _, name := range m.CustomToolNames {
					if name != "" {
						customTools[name] = struct{}{}
					}
				}
			}

		case ampEventDelta:
			var d ampDeltaPayload
			if json.Unmarshal(ev.Data, &d) == nil {
				content.WriteString(d.Text)
				thinking.WriteString(d.Thinking)
				if d.Signature != "" && signature == nil {
					sig := d.Signature
					signature = &sig
				}
			}

		case ampEventToolCall:
			var tc ampToolCallPayload
			if json.Unmarshal(ev.Data, &tc) == nil {
				for len(toolCalls) <= tc.Index {
					toolCalls = append(toolCalls, &llm.ToolCall{Index: len(toolCalls), Type: "function"})
				}
				target := toolCalls[tc.Index]
				if tc.ID != "" {
					target.ID = tc.ID
				}
				if tc.Name != "" {
					target.Function.Name = tc.Name
				}
				if tc.Arguments != "" {
					target.Function.Arguments += tc.Arguments
				}
			}

		case ampEventFinish:
			var f ampFinishPayload
			if json.Unmarshal(ev.Data, &f) == nil {
				finished = true
				if f.UpstreamModel != "" {
					model = f.UpstreamModel
				}
				reason := mapStopReason(f.StopReason)
				finishReason = &reason
				usage = toLLMUsage(f.Usage)

				meta := ensureMeta()
				meta.MessageID = f.MessageID
				meta.Model = f.UpstreamModel
				meta.RawUpstreamModel = f.RawUpstream
			}

		case ampEventEnrichment:
			var en ampEnrichmentPayload
			if json.Unmarshal(ev.Data, &en) == nil {
				meta := ensureMeta()
				meta.BillingRoute = en.BillingRoute
				meta.PaidCreditsUsed = en.PaidCreditsUsed
				meta.ModelRouting = en.ModelRouting
				meta.CostInfo = en.CostInfo
				meta.ContextAnalysis = en.ContextAnalysis
				if en.CostInfo != nil && en.CostInfo.CostBreakdownURL != "" {
					meta.CostBreakdownURL = en.CostInfo.CostBreakdownURL
				}
			}

		case ampEventDone:
			finished = true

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
			streamErr = &llm.ResponseError{
				StatusCode: statusCode,
				Detail: llm.ErrorDetail{
					Message: msg,
					Type:    errType,
					Code:    e.Code,
				},
			}
		}
	}

	if streamErr != nil {
		return nil, ampMeta, llm.ResponseMeta{}, streamErr
	}
	if requireFinished && !finished {
		return nil, ampMeta, llm.ResponseMeta{}, llm.ErrStreamIncomplete
	}

	if id == "" {
		id = "amp-" + NewMessageID()
	}

	msg := &llm.Message{
		Role:               "assistant",
		Content:            llm.MessageContent{Content: lo.ToPtr(content.String())},
		ReasoningSignature: signature,
	}
	if thinking.Len() > 0 {
		msg.ReasoningContent = lo.ToPtr(thinking.String())
	}
	for _, tc := range toolCalls {
		if _, isCustom := customTools[tc.Function.Name]; isCustom {
			inputText, err := unwrapCustomToolInput(tc.Function.Arguments)
			if err != nil {
				return nil, ampMeta, llm.ResponseMeta{}, &llm.ResponseError{
					StatusCode: 502,
					Detail: llm.ErrorDetail{
						Message: err.Error(),
						Type:    "upstream_error",
						Code:    "invalid_custom_tool_input",
					},
				}
			}
			msg.ToolCalls = append(msg.ToolCalls, llm.ToolCall{
				Index: tc.Index,
				ID:    tc.ID,
				Type:  llm.ToolTypeResponsesCustomTool,
				ResponseCustomToolCall: &llm.ResponseCustomToolCall{
					CallID: tc.ID,
					Name:   tc.Function.Name,
					Input:  inputText,
				},
			})
			continue
		}
		if tc.Function.Arguments == "" {
			tc.Function.Arguments = "{}"
		}
		msg.ToolCalls = append(msg.ToolCalls, *tc)
	}

	resp := &llm.Response{
		ID:      id,
		Object:  "chat.completion",
		Created: created,
		Model:   model,
		Usage:   usage,
		Choices: []llm.Choice{{
			Index:        0,
			Message:      msg,
			FinishReason: finishReason,
		}},
	}

	respMeta := llm.ResponseMeta{
		ID:                 resp.ID,
		Usage:              usage,
		Completed:          finished,
		AccountingEvidence: llm.AccountingEvidenceUnavailable,
	}
	if finished && usage != nil {
		respMeta.AccountingEvidence = llm.AccountingEvidenceExplicitFinal
	}

	return resp, ampMeta, respMeta, nil
}
