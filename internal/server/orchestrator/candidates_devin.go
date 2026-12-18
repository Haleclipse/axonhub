// 职责: 在候选渠道选择阶段排除处于回落暂停或手动暂停窗口中的 devin 渠道。
// 关联文件:
//   internal/server/orchestrator/select_candidates.go
//   internal/server/biz/channel_llm_devin.go
// 注意事项:
//   仅对 channel.TypeDevin 生效，其他渠道原样放行。

package orchestrator

import (
	"context"
	"time"

	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/server/biz"
	"github.com/looplj/axonhub/llm"
)

// WithDevinPauseSelector wraps selector so paused Devin channels are excluded during cooldown.
func WithDevinPauseSelector(selector CandidateSelector) CandidateSelector {
	return &devinPauseSelector{base: selector}
}

type devinPauseSelector struct {
	base CandidateSelector
}

func (s *devinPauseSelector) Select(ctx context.Context, req *llm.Request) ([]*ChannelModelsCandidate, error) {
	candidates, err := s.base.Select(ctx, req)
	if err != nil || len(candidates) == 0 {
		return candidates, err
	}
	now := time.Now()
	filtered := make([]*ChannelModelsCandidate, 0, len(candidates))
	for _, c := range candidates {
		if c != nil && c.Channel != nil && c.Channel.Channel != nil && c.Channel.Type == channel.TypeDevin {
			if biz.IsDevinChannelPaused(c.Channel.Channel, now) {
				continue
			}
		}
		filtered = append(filtered, c)
	}
	return filtered, nil
}
