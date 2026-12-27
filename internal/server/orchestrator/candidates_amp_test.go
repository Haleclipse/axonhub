// 职责: 验证 Amp 候选渠道暂停选择器在开启回落保护时跳过冷却中的渠道，关闭开关时正常放行。
// 关联文件:
//   internal/server/orchestrator/candidates_amp.go
//   internal/server/biz/channel_llm_amp.go
// 遵循的 Rules:
//   .agents/rules/go-general.md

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
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/oauth"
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

func TestWithAmpPauseSelector_ProviderFamilyIsolationAndCanRetryStop(t *testing.T) {
	const ampChID = 887767
	defer biz.ClearAmpRuntimePause(ampChID)
	biz.SetAmpProviderRuntimePause(ampChID, "openai", time.Now().Add(30*time.Minute), amp.PauseReasonSubscriptionQuota)

	ampEntCh := &ent.Channel{
		ID:       ampChID,
		Type:     channel.TypeAmp,
		Settings: &objects.ChannelSettings{Amp: &objects.ChannelAmpSettings{PreventPaidCreditFallback: lo.ToPtr(false)}},
	}
	ampOpenAICand := &ChannelModelsCandidate{
		Channel: &biz.Channel{Channel: ampEntCh},
		Models:  []biz.ChannelModelEntry{{ActualModel: "openai/gpt-6.3-astra"}},
	}
	ampClaudeCand := &ChannelModelsCandidate{
		Channel: &biz.Channel{Channel: ampEntCh},
		Models:  []biz.ChannelModelEntry{{ActualModel: "anthropic/claude-opus-5-6"}},
	}
	backupCand := &ChannelModelsCandidate{
		Channel: &biz.Channel{Channel: &ent.Channel{ID: 456, Type: channel.TypeOpenai}},
	}

	// OpenAI request skips paused Amp OpenAI family and falls through to backup channel.
	selOpenAI := WithAmpPauseSelector(stubAmpSelector{candidates: []*ChannelModelsCandidate{ampOpenAICand, backupCand}})
	gotOpenAI, err := selOpenAI.Select(context.Background(), &llm.Request{Model: "openai/gpt-6.3-astra"})
	require.NoError(t, err)
	require.Len(t, gotOpenAI, 1)
	require.Same(t, backupCand, gotOpenAI[0])

	// Anthropic/Claude request on the exact same Amp channel is NOT blocked.
	selClaude := WithAmpPauseSelector(stubAmpSelector{candidates: []*ChannelModelsCandidate{ampClaudeCand, backupCand}})
	gotClaude, err := selClaude.Select(context.Background(), &llm.Request{Model: "anthropic/claude-opus-5-6"})
	require.NoError(t, err)
	require.Len(t, gotClaude, 2)
	require.Same(t, ampClaudeCand, gotClaude[0])

	// PersistentOutboundTransformer.CanRetry must NOT retry Amp on MODEL_PROVIDER_ERROR (even with 502) or 429 quota error.
	outbound := &PersistentOutboundTransformer{
		state: &PersistenceState{
			CurrentCandidate: &ChannelModelsCandidate{
				Channel: &biz.Channel{Channel: &ent.Channel{ID: 887768, Type: channel.TypeAmp}},
				Models: []biz.ChannelModelEntry{
					{ActualModel: "openai/gpt-6.3-astra"},
					{ActualModel: "openai/gpt-6-luna"},
				},
			},
			CurrentModelIndex: 0,
		},
	}
	require.False(t, outbound.CanRetry(&llm.ResponseError{
		StatusCode: http.StatusBadGateway,
		Detail:     llm.ErrorDetail{Code: "MODEL_PROVIDER_ERROR", Message: "upstream 502"},
	}), "Amp MODEL_PROVIDER_ERROR must stop same-channel retries even when status is 502")
	require.False(t, outbound.CanRetry(&llm.ResponseError{
		StatusCode: http.StatusTooManyRequests,
		Detail:     llm.ErrorDetail{Code: "subscription_sharing_usage_limit_exceeded", Message: "limit reached"},
	}), "Amp subscription quota error must stop same-channel retries")
}

func TestAmpOutbound_HeaderIsolationAndCustomToolPreservation(t *testing.T) {
	ctx := context.Background()
	tp, err := amp.NewTokenProvider(amp.TokenProviderParams{
		BaseURL:     amp.DefaultBaseURL,
		Credentials: &oauth.OAuthCredentials{AccessToken: "sgamp_test_key"},
		StaticKey:   true,
	})
	require.NoError(t, err)

	tr, err := amp.NewOutboundTransformerWithConfig(&amp.Config{
		BaseURL:       amp.DefaultBaseURL,
		TokenProvider: tp,
	})
	require.NoError(t, err)

	wantUA := amp.DefaultUserAgent(amp.DefaultCLIVersion)

	for _, passThrough := range []bool{false, true} {
		ch := &biz.Channel{
			Channel: &ent.Channel{
				ID:   301,
				Name: "amp-test",
				Type: channel.TypeAmp,
				Settings: &objects.ChannelSettings{
					PassThroughUserAgent: lo.ToPtr(passThrough),
					HeaderOverrideOperations: []objects.OverrideOperation{
						{Op: objects.OverrideOpSet, Path: "User-Agent", Value: "custom-override/9.9"},
						{Op: objects.OverrideOpSet, Path: "X-Custom-Leak", Value: "should-not-appear"},
						{Op: objects.OverrideOpDelete, Path: "X-Amp-Client-Version"},
					},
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
						Headers: http.Header{
							"User-Agent":    []string{"codex_cli_rs/0.99.0"},
							"X-Client-Leak": []string{"inbound-secret"},
						},
					},
				},
				Settings: &RequestSettings{UserAgentPassThrough: passThrough},
			},
		}

		req, err := tr.TransformRequest(ctx, &llm.Request{
			Model: "openai/gpt-6-luna",
			Messages: []llm.Message{
				{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}},
			},
		})
		require.NoError(t, err)

		processed, err := applyUserAgentPassThrough(outbound).OnOutboundRawRequest(ctx, req)
		require.NoError(t, err)
		processed, err = applyOverrideRequestHeaders(outbound).OnOutboundRawRequest(ctx, processed)
		require.NoError(t, err)

		require.Equal(t, wantUA, processed.Headers.Get("User-Agent"), "passThroughUserAgent=%v must preserve Amp-CLI User-Agent", passThrough)
		require.Equal(t, "CLI", processed.Headers.Get("X-Amp-Client-Application"))
		require.Equal(t, "cli", processed.Headers.Get("X-Amp-Client-Type"))
		require.Equal(t, amp.DefaultCLIVersion, processed.Headers.Get("X-Amp-Client-Version"))
		require.Empty(t, processed.Headers.Get("X-Custom-Leak"), "channel header overrides must not mutate Amp requests")
		require.Empty(t, processed.Headers.Get("X-Client-Leak"))
		require.Empty(t, processed.Headers.Get("X-Amp-Client-Bundle"))
		require.Empty(t, processed.Headers.Get("X-Amp-Execute-Mode"))
	}

	// Responses custom tool calls (e.g. Codex apply_patch) must survive routing to amp/thread.
	inReq := &llm.Request{
		APIFormat: llm.APIFormatOpenAIResponse,
		Model:     "openai/gpt-6.3-astra",
		Messages: []llm.Message{
			{
				Role: "assistant",
				ToolCalls: []llm.ToolCall{{
					ID:   "call_patch_1",
					Type: llm.ToolTypeResponsesCustomTool,
					ResponseCustomToolCall: &llm.ResponseCustomToolCall{
						CallID: "call_patch_1",
						Name:   "apply_patch",
						Input:  "*** Begin Patch\n+ok\n*** End Patch",
					},
				}},
			},
		},
	}
	kept := filterResponseCustomToolMessagesForNonResponsesOutbound(inReq, llm.APIFormatAmpThread)
	require.Len(t, kept.Messages, 1)
	require.Len(t, kept.Messages[0].ToolCalls, 1)
	require.Equal(t, "apply_patch", kept.Messages[0].ToolCalls[0].ResponseCustomToolCall.Name)
}
