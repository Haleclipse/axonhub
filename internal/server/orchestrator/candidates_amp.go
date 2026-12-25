// 职责: 在候选渠道选择阶段排除因开启付费额度回落保护而处于冷却暂停中的 amp 渠道。
// 关联文件:
//   internal/server/orchestrator/select_candidates.go
//   internal/server/biz/channel_llm_amp.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   仅对 channel.TypeAmp 生效，且当渠道未开启 PreventPaidCreditFallback 开关时直接放行。

package orchestrator

import (
	"context"
	"time"

	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/server/biz"
	"github.com/looplj/axonhub/llm"
)

// WithAmpPauseSelector wraps selector so Amp channels paused by fallback protection are skipped during cooldown.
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
	now := time.Now()
	filtered := make([]*ChannelModelsCandidate, 0, len(candidates))
	for _, c := range candidates {
		if c != nil && c.Channel != nil && c.Channel.Channel != nil && c.Channel.Type == channel.TypeAmp {
			if biz.IsAmpChannelPaused(c.Channel.Channel, now) {
				continue
			}
		}
		filtered = append(filtered, c)
	}
	return filtered, nil
}
