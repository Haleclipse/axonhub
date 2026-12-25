// 职责: 验证 Amp 候选渠道暂停选择器在开启回落保护时跳过冷却中的渠道，关闭开关时正常放行。
// 关联文件:
//   internal/server/orchestrator/candidates_amp.go
//   internal/server/biz/channel_llm_amp.go
// 遵循的 Rules:
//   .agents/rules/go-general.md

package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/server/biz"
	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/transformer/amp"
)

type stubAmpSelector struct {
	candidates []*ChannelModelsCandidate
}

func (s stubAmpSelector) Select(_ context.Context, _ *llm.Request) ([]*ChannelModelsCandidate, error) {
	return s.candidates, nil
}

func TestWithAmpPauseSelector(t *testing.T) {
	const ampChID = 887766
	defer biz.ClearAmpRuntimePause(ampChID)
	biz.SetAmpRuntimePause(ampChID, time.Now().Add(10*time.Minute), amp.PauseReasonPaidCreditFallback)

	pausedCandidate := &ChannelModelsCandidate{
		Channel: &biz.Channel{
			Channel: &ent.Channel{
				ID:       ampChID,
				Type:     channel.TypeAmp,
				Settings: &objects.ChannelSettings{Amp: &objects.ChannelAmpSettings{PreventPaidCreditFallback: lo.ToPtr(true)}},
			},
		},
	}
	unprotectedCandidate := &ChannelModelsCandidate{
		Channel: &biz.Channel{
			Channel: &ent.Channel{
				ID:       ampChID,
				Type:     channel.TypeAmp,
				Settings: &objects.ChannelSettings{Amp: &objects.ChannelAmpSettings{PreventPaidCreditFallback: lo.ToPtr(false)}},
			},
		},
	}
	otherCandidate := &ChannelModelsCandidate{
		Channel: &biz.Channel{
			Channel: &ent.Channel{
				ID:   123,
				Type: channel.TypeOpenai,
			},
		},
	}

	sel := WithAmpPauseSelector(stubAmpSelector{candidates: []*ChannelModelsCandidate{pausedCandidate, unprotectedCandidate, otherCandidate}})
	got, err := sel.Select(context.Background(), &llm.Request{Model: "openai/gpt-6-luna"})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Same(t, unprotectedCandidate, got[0])
	require.Same(t, otherCandidate, got[1])
}
