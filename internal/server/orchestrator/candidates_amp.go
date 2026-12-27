// 职责: 在候选渠道选择阶段排除处于冷却暂停中的 amp 渠道（包含付费额度回落保护与订阅配额/额度耗尽按提供商族熔断）。
// 关联文件:
//   internal/server/orchestrator/select_candidates.go
//   internal/server/biz/channel_llm_amp.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   仅对 channel.TypeAmp 生效；付费回落暂停受 PreventPaidCreditFallback 控制，
//   订阅配额/额度耗尽按模型提供商族（如 openai/anthropic）无条件跳过，避免继续向已耗尽的订阅渠道发请求。

package orchestrator

import (
	"context"
	"time"

	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/server/biz"
	"github.com/looplj/axonhub/llm"
)

// WithAmpPauseSelector wraps selector so paused Amp channels/provider families are skipped during cooldown.
func WithAmpPauseSelector(selector CandidateSelector) CandidateSelector {
	return &ampPauseSelector{base: selector}
}

type ampPauseSelector struct {
	base CandidateSelector
}

func (s *ampPauseSelector) Select(ctx context.Context, req *llm.Request) ([]*ChannelModelsCandidate, error) {
	candidates, err := s.base.Select(ctx, req)
	if err != nil || len(candidates) == 0 {
		return candidates, err
	}
	reqModel := ""
	if req != nil {
		reqModel = req.Model
	}
	now := time.Now()
	filtered := make([]*ChannelModelsCandidate, 0, len(candidates))
	for _, c := range candidates {
		if c != nil && c.Channel != nil && c.Channel.Channel != nil && c.Channel.Type == channel.TypeAmp {
			if isAmpCandidatePaused(c, reqModel, now) {
				continue
			}
		}
		filtered = append(filtered, c)
	}
	return filtered, nil
}

func isAmpCandidatePaused(c *ChannelModelsCandidate, reqModel string, now time.Time) bool {
	if len(c.Models) == 0 {
		return biz.IsAmpChannelPausedForModel(c.Channel.Channel, reqModel, now)
	}
	for _, m := range c.Models {
		modelID := m.ActualModel
		if modelID == "" {
			modelID = reqModel
		}
		if !biz.IsAmpChannelPausedForModel(c.Channel.Channel, modelID, now) {
			return false
		}
	}
	return true
}
