package orchestrator

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/server/biz"
	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/auth"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/transformer/devin"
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

func TestDevinOutbound_PassThroughUserAgentAndCustomToolPreservation(t *testing.T) {
	ctx := context.Background()
	tr, err := devin.NewOutboundTransformerWithConfig(&devin.Config{
		APIKeyProvider: auth.NewStaticKeyProvider("devin-session-token$test"),
	})
	require.NoError(t, err)

	for _, passThrough := range []bool{false, true} {
		ch := &biz.Channel{
			Channel: &ent.Channel{
				ID:   201,
				Name: "devin-test",
				Type: channel.TypeDevin,
				Settings: &objects.ChannelSettings{
					PassThroughUserAgent: lo.ToPtr(passThrough),
				},
			},
			Outbound: tr,
		}
		outbound := &PersistentOutboundTransformer{
			wrapped: tr,
			state: &PersistenceState{
				CurrentCandidate: &ChannelModelsCandidate{Channel: ch},
				LlmRequest: &llm.Request{
					RawRequest: &httpclient.Request{
						Headers: http.Header{"User-Agent": []string{"codex_cli_rs/0.99.0"}},
					},
				},
				Settings: &RequestSettings{UserAgentPassThrough: passThrough},
			},
		}

		req, err := tr.TransformRequest(ctx, &llm.Request{
			Model: "gpt-6-sol",
			Messages: []llm.Message{
				{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}},
			},
		})
		require.NoError(t, err)

		processed, err := applyUserAgentPassThrough(outbound).OnOutboundRawRequest(ctx, req)
		require.NoError(t, err)
		_, hasUA := processed.Headers["User-Agent"]
		require.False(t, hasUA, "passThroughUserAgent=%v must not inject User-Agent into Devin headers", passThrough)
	}

	// Responses custom tool calls (e.g. Codex apply_patch) must survive routing to devin/chat.
	inReq := &llm.Request{
		APIFormat: llm.APIFormatOpenAIResponse,
		Model:     "gpt-6.3-astra",
		Messages: []llm.Message{
			{
				Role: "assistant",
				ToolCalls: []llm.ToolCall{{
					ID:   "call_1",
					Type: llm.ToolTypeResponsesCustomTool,
					ResponseCustomToolCall: &llm.ResponseCustomToolCall{
						CallID: "call_1",
						Name:   "apply_patch",
						Input:  "*** Begin Patch",
					},
				}},
			},
		},
	}
	kept := filterResponseCustomToolMessagesForNonResponsesOutbound(inReq, llm.APIFormatDevinChat)
	require.Len(t, kept.Messages, 1)
	require.Len(t, kept.Messages[0].ToolCalls, 1)
	require.Equal(t, "apply_patch", kept.Messages[0].ToolCalls[0].ResponseCustomToolCall.Name)
}
