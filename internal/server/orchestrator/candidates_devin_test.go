package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/server/biz"
	"github.com/looplj/axonhub/llm"
)

type staticCandidateSelector struct {
	candidates []*ChannelModelsCandidate
}

func (s staticCandidateSelector) Select(_ context.Context, _ *llm.Request) ([]*ChannelModelsCandidate, error) {
	return s.candidates, nil
}

func TestWithDevinPauseSelector_SkipsPausedDevinOnly(t *testing.T) {
	future := time.Now().Add(30 * time.Minute)
	pausedDevin := &ChannelModelsCandidate{
		Channel: &biz.Channel{
			Channel: &ent.Channel{
				ID:   101,
				Type: channel.TypeDevin,
				Settings: &objects.ChannelSettings{
					Devin: &objects.ChannelDevinSettings{PausedUntil: &future, PauseReason: "manual"},
				},
			},
		},
	}
	activeDevin := &ChannelModelsCandidate{
		Channel: &biz.Channel{
			Channel: &ent.Channel{
				ID:   102,
				Type: channel.TypeDevin,
			},
		},
	}
	otherChannel := &ChannelModelsCandidate{
		Channel: &biz.Channel{
			Channel: &ent.Channel{
				ID:   103,
				Type: channel.TypeOpenai,
				Settings: &objects.ChannelSettings{
					Devin: &objects.ChannelDevinSettings{PausedUntil: &future},
				},
			},
		},
	}

	selector := WithDevinPauseSelector(staticCandidateSelector{
		candidates: []*ChannelModelsCandidate{pausedDevin, activeDevin, otherChannel},
	})

	got, err := selector.Select(context.Background(), &llm.Request{Model: "gpt-6-astra"})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, 102, got[0].Channel.ID)
	require.Equal(t, 103, got[1].Channel.ID)
}
