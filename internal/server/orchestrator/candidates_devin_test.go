package orchestrator

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/ent/enttest"
	"github.com/looplj/axonhub/internal/ent/request"
	"github.com/looplj/axonhub/internal/ent/requestexecution"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/pkg/xcache"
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

func TestDevinOutboundPersistentStream_FinalizesCompletedAndUsageLog(t *testing.T) {
	ctx := authz.WithTestBypass(context.Background())
	client := enttest.NewEntClient(t, "sqlite3", "file:devin_outbound_stream?mode=memory&_fk=0")
	t.Cleanup(func() { _ = client.Close() })
	ctx = ent.NewContext(ctx, client)

	systemService := biz.NewSystemService(biz.SystemServiceParams{Ent: client})
	require.NoError(t, systemService.SetStoragePolicy(ctx, &biz.StoragePolicy{
		StoreChunks:       true,
		StoreRequestBody:  true,
		StoreResponseBody: true,
	}))
	channelService := biz.NewChannelServiceForTest(client)
	usageLogService := biz.NewUsageLogService(client, systemService, channelService)
	requestService := biz.NewRequestService(client, xcache.Config{Mode: xcache.ModeMemory}, systemService, usageLogService, nil, nil)

	project, err := client.Project.Create().SetName("devin-project").Save(ctx)
	require.NoError(t, err)
	ch, err := client.Channel.Create().
		SetType(channel.TypeDevin).
		SetName("Devin").
		SetBaseURL(devin.DefaultBaseURL).
		SetCredentials(objects.ChannelCredentials{APIKey: "devin-session-token$test"}).
		SetSupportedModels([]string{"gpt-6.3-astra"}).
		SetDefaultTestModel("gpt-6.3-astra").
		Save(ctx)
	require.NoError(t, err)

	replyCount := 0
	tr, err := devin.NewOutboundTransformerWithConfig(&devin.Config{
		APIKeyProvider: auth.NewStaticKeyProvider("devin-session-token$test"),
		OnReply: func(_ context.Context, _ devin.ReplyEvent) {
			replyCount++
		},
	})
	require.NoError(t, err)

	providerReq, err := tr.TransformRequest(ctx, &llm.Request{
		Model:           "gpt-6.3-astra",
		ReasoningEffort: "xhigh",
		Messages:        []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("ping")}}},
	})
	require.NoError(t, err)

	t.Run("completed stream persists response body, usage log, and normalized upstream model", func(t *testing.T) {
		replyCount = 0
		reqRow, err := client.Request.Create().
			SetProjectID(project.ID).
			SetChannelID(ch.ID).
			SetModelID("gpt-6.3-astra").
			SetFormat(llm.APIFormatOpenAIResponse.String()).
			SetStatus(request.StatusProcessing).
			SetRequestBody([]byte(`{"model":"gpt-6.3-astra","stream":true}`)).
			SetStream(true).
			Save(ctx)
		require.NoError(t, err)

		execRow, err := client.RequestExecution.Create().
			SetRequestID(reqRow.ID).
			SetProjectID(project.ID).
			SetChannelID(ch.ID).
			SetModelID("gpt-6.3-astra").
			SetFormat(llm.APIFormatDevinChat.String()).
			SetStatus(requestexecution.StatusProcessing).
			SetRequestBody(providerReq.JSONBody).
			SetStream(true).
			Save(ctx)
		require.NoError(t, err)

		events := []*httpclient.StreamEvent{
			{Type: "frame", Data: []byte(`{"usage":[{"api_provider":87,"model_uid":"gpt-6-3-astra-xhigh"}]}`)},
			{Type: "frame", Data: []byte(`{"thinking":"plan","text":"PONG","signature":"sig-ok"}`)},
			{Type: "frame", Data: []byte(`{"stop_reason":0,"usage":[{"input_tokens":120,"cache_read_tokens":30,"output_tokens":15}]}`)},
			{Type: "end_stream", Data: []byte(`{}`)},
		}

		perf := &biz.PerformanceRecord{
			StartTime:      time.Now().Add(-time.Second),
			FirstTokenTime: lo.ToPtr(time.Now().Add(-500 * time.Millisecond)),
			Stream:         true,
		}
		state := &PersistenceState{
			RawProviderRequest: providerReq,
			ChannelService:     channelService,
		}

		persistent := NewOutboundPersistentStream(
			ctx,
			&sliceEventStream{events: events},
			reqRow,
			execRow,
			requestService,
			usageLogService,
			tr,
			perf,
			state,
		)
		// Drain via TransformStream just like the real pipeline does.
		llmStream, err := tr.TransformStream(ctx, providerReq, persistent)
		require.NoError(t, err)
		for llmStream.Next() {
			_ = llmStream.Current()
		}
		require.NoError(t, llmStream.Err())
		require.NoError(t, llmStream.Close())
		require.NoError(t, persistent.Close())

		saved, err := client.RequestExecution.Get(ctx, execRow.ID)
		require.NoError(t, err)
		require.Equal(t, requestexecution.StatusCompleted, saved.Status)
		require.Empty(t, saved.ErrorMessage)
		require.Equal(t, "gpt-6.3-astra", saved.UpstreamModelID)
		require.NotEmpty(t, saved.ResponseBody)
		require.Equal(t, "PONG", gjson.GetBytes(saved.ResponseBody, "choices.0.message.content").String())
		require.Equal(t, "plan", gjson.GetBytes(saved.ResponseBody, "choices.0.message.reasoning_content").String())
		require.Equal(t, "gpt-6-3-astra-xhigh", gjson.GetBytes(saved.ResponseBody, "devin.model_uid").String())
		require.Equal(t, "chatgpt_plan", gjson.GetBytes(saved.ResponseBody, "devin.billing_route").String())
		require.Equal(t, int64(87), gjson.GetBytes(saved.ResponseBody, "devin.api_provider").Int())
		require.Len(t, saved.ResponseChunks, 4)
		require.Equal(t, "PONG", gjson.GetBytes(saved.ResponseChunks[1], "data.text").String())
		require.Equal(t, "plan", gjson.GetBytes(saved.ResponseChunks[1], "data.thinking").String())
		require.Equal(t, 1, replyCount, "OnReply must run once during TransformStream and not double-fire in AggregateStreamChunks")

		usageLogs, err := client.UsageLog.Query().All(ctx)
		require.NoError(t, err)
		require.Len(t, usageLogs, 1)
		require.Equal(t, int64(150), usageLogs[0].PromptTokens)
		require.Equal(t, int64(15), usageLogs[0].CompletionTokens)
		require.Equal(t, int64(30), usageLogs[0].PromptCachedTokens)
	})

	t.Run("error end_stream marks execution failed with error message", func(t *testing.T) {
		reqRow, err := client.Request.Create().
			SetProjectID(project.ID).
			SetChannelID(ch.ID).
			SetModelID("gpt-6.3-astra").
			SetFormat(llm.APIFormatOpenAIResponse.String()).
			SetStatus(request.StatusProcessing).
			SetRequestBody([]byte(`{"model":"gpt-6.3-astra","stream":true}`)).
			SetStream(true).
			Save(ctx)
		require.NoError(t, err)

		execRow, err := client.RequestExecution.Create().
			SetRequestID(reqRow.ID).
			SetProjectID(project.ID).
			SetChannelID(ch.ID).
			SetModelID("gpt-6.3-astra").
			SetFormat(llm.APIFormatDevinChat.String()).
			SetStatus(requestexecution.StatusProcessing).
			SetRequestBody(providerReq.JSONBody).
			SetStream(true).
			Save(ctx)
		require.NoError(t, err)

		events := []*httpclient.StreamEvent{
			{Type: "end_stream", Data: []byte(`{"code":"resource_exhausted","message":"quota reached"}`)},
		}
		persistent := NewOutboundPersistentStream(
			ctx,
			&sliceEventStream{events: events},
			reqRow,
			execRow,
			requestService,
			usageLogService,
			tr,
			&biz.PerformanceRecord{StartTime: time.Now().Add(-time.Second), Stream: true},
			&PersistenceState{RawProviderRequest: providerReq, ChannelService: channelService},
		)
		require.True(t, persistent.Next())
		_ = persistent.Current()
		require.False(t, persistent.Next())
		require.NoError(t, persistent.Close())

		saved, err := client.RequestExecution.Get(ctx, execRow.ID)
		require.NoError(t, err)
		require.Equal(t, requestexecution.StatusFailed, saved.Status)
		require.Equal(t, "quota reached", saved.ErrorMessage)
	})

	t.Run("dropped stream without end_stream marks execution failed", func(t *testing.T) {
		reqRow, err := client.Request.Create().
			SetProjectID(project.ID).
			SetChannelID(ch.ID).
			SetModelID("gpt-6.3-astra").
			SetFormat(llm.APIFormatOpenAIResponse.String()).
			SetStatus(request.StatusProcessing).
			SetRequestBody([]byte(`{"model":"gpt-6.3-astra","stream":true}`)).
			SetStream(true).
			Save(ctx)
		require.NoError(t, err)

		execRow, err := client.RequestExecution.Create().
			SetRequestID(reqRow.ID).
			SetProjectID(project.ID).
			SetChannelID(ch.ID).
			SetModelID("gpt-6.3-astra").
			SetFormat(llm.APIFormatDevinChat.String()).
			SetStatus(requestexecution.StatusProcessing).
			SetRequestBody(providerReq.JSONBody).
			SetStream(true).
			Save(ctx)
		require.NoError(t, err)

		events := []*httpclient.StreamEvent{
			{Type: "frame", Data: []byte(`{"usage":[{"api_provider":87,"model_uid":"gpt-6-3-astra-xhigh"}]}`)},
			{Type: "frame", Data: []byte(`{"text":"partial"}`)},
		}
		persistent := NewOutboundPersistentStream(
			ctx,
			&sliceEventStream{events: events},
			reqRow,
			execRow,
			requestService,
			usageLogService,
			tr,
			&biz.PerformanceRecord{StartTime: time.Now().Add(-time.Second), Stream: true},
			&PersistenceState{RawProviderRequest: providerReq, ChannelService: channelService},
		)
		for persistent.Next() {
			_ = persistent.Current()
		}
		require.NoError(t, persistent.Close())

		saved, err := client.RequestExecution.Get(ctx, execRow.ID)
		require.NoError(t, err)
		require.Equal(t, requestexecution.StatusFailed, saved.Status)
		require.Contains(t, saved.ErrorMessage, "stream ended without terminal event")
	})
}
