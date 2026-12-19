package biz

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/streams"
	"github.com/looplj/axonhub/llm/transformer/devin"
)

func TestValidateDevinBaseURL(t *testing.T) {
	require.NoError(t, validateDevinBaseURL(""))
	require.NoError(t, validateDevinBaseURL("https://server.codeium.com"))
	require.NoError(t, validateDevinBaseURL("https://proxy.example.com/devin##"))
	require.Error(t, validateDevinBaseURL("http://server.codeium.com"))
	require.Error(t, validateDevinBaseURL("ftp://server.codeium.com"))
	require.Error(t, validateDevinBaseURL("https://"))
}

func TestNormalizeDevinSettings(t *testing.T) {
	// Empty or unknown fallbackMode normalizes to "strict"; whitespace is trimmed.
	s := &objects.ChannelSettings{
		Devin: &objects.ChannelDevinSettings{
			FallbackMode:  "",
			ClientVersion: " 3000.17.16 ",
			PauseReason:   " manual ",
		},
	}
	normalizeDevinSettings(s)
	require.Equal(t, "strict", s.Devin.FallbackMode)
	require.Equal(t, "3000.17.16", s.Devin.ClientVersion)
	require.Equal(t, "manual", s.Devin.PauseReason)

	s2 := &objects.ChannelSettings{
		Devin: &objects.ChannelDevinSettings{FallbackMode: " LENIENT "},
	}
	normalizeDevinSettings(s2)
	require.Equal(t, "lenient", s2.Devin.FallbackMode)

	// Nil settings and nil Devin block are safe no-ops.
	normalizeDevinSettings(nil)
	normalizeDevinSettings(&objects.ChannelSettings{})
}

func TestDevinBuiltInModels(t *testing.T) {
	models := devinBuiltInModels()
	require.Len(t, models, len(devin.Models))
	ids := make([]string, len(models))
	for i, m := range models {
		ids[i] = m.ID
	}
	require.Equal(t, devin.Models, ids)
	require.Contains(t, ids, "swe-2.1")
}

func TestDevinRuntimePauseFallbackAndTokenChecks(t *testing.T) {
	const channelID = 987654321
	devinRuntimeMu.Lock()
	delete(devinRuntimes, channelID)
	devinRuntimeMu.Unlock()
	t.Cleanup(func() {
		devinRuntimeMu.Lock()
		delete(devinRuntimes, channelID)
		devinRuntimeMu.Unlock()
	})

	ch := &ent.Channel{ID: channelID, Type: channel.TypeDevin}
	now := time.Now()
	require.False(t, IsDevinChannelPaused(nil, now))
	require.False(t, IsDevinChannelPaused(ch, now))

	// Manual pause in channel settings blocks immediately.
	future := now.Add(15 * time.Minute)
	manualCh := &ent.Channel{
		ID:   channelID,
		Type: channel.TypeDevin,
		Settings: &objects.ChannelSettings{
			Devin: &objects.ChannelDevinSettings{PausedUntil: &future, PauseReason: "manual"},
		},
	}
	require.True(t, IsDevinChannelPaused(manualCh, now))
	require.False(t, IsDevinChannelPaused(manualCh, future.Add(time.Second)))

	// Runtime fallback pause updates counters and blocks selection.
	recordDevinFallback(channelID, devin.FallbackEvent{
		APIProvider: devin.ProviderDevinCredits,
		Cooldown:    10 * time.Minute,
		Aborted:     true,
	})
	require.True(t, IsDevinChannelPaused(ch, time.Now()))
	snap := GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, int64(1), snap.DevinCredits)
	require.Equal(t, int64(1), snap.Aborted)
	require.Equal(t, string(devin.PauseReasonFallback), snap.PauseReason)
	require.NotNil(t, snap.PausedUntil)
	require.NotNil(t, snap.LastFallback)

	// Clearing runtime pause lifts block without erasing historical counters.
	ClearDevinRuntimePause(channelID)
	require.False(t, IsDevinChannelPaused(ch, time.Now()))
	snap = GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, int64(1), snap.DevinCredits)
	require.Equal(t, int64(1), snap.Aborted)
	require.Nil(t, snap.PausedUntil)
	require.Empty(t, snap.PauseReason)

	// Token verification states escalate pause windows cleanly.
	recordDevinTokenCheck(channelID, devin.TokenCheckValid)
	snap = GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, string(devin.PauseReasonToken), snap.PauseReason)
	require.NotNil(t, snap.PausedUntil)
	require.WithinDuration(t, time.Now().Add(devin.TokenValidPause), *snap.PausedUntil, 5*time.Second)

	recordDevinTokenCheck(channelID, devin.TokenCheckUnknown)
	snap = GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, string(devin.PauseReasonToken), snap.PauseReason)
	require.WithinDuration(t, time.Now().Add(devin.TokenSuspectPause), *snap.PausedUntil, 5*time.Second)

	recordDevinTokenCheck(channelID, devin.TokenCheckInvalid)
	snap = GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, "token_invalid", snap.PauseReason)
	require.WithinDuration(t, time.Now().Add(24*time.Hour), *snap.PausedUntil, 5*time.Second)

	// Plan reply updates ChatGPT plan count and estimated credits.
	recordDevinReply(channelID, devin.ReplyEvent{
		Model:           "gpt-6.3-astra",
		PlanBilled:      true,
		ProviderSeen:    true,
		APIProvider:     devin.ProviderChatGPTPlan,
		InputTokens:     500_000,
		CacheReadTokens: 500_000,
		OutputTokens:    100_000,
	})
	snap = GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, int64(1), snap.ChatGPTPlan)
	require.Equal(t, int64(1), snap.GPTRequests)
	require.Equal(t, uint64(1_000_000), snap.GPTInputTokens)
	require.Equal(t, uint64(500_000), snap.GPTCacheReadTokens)
	require.Equal(t, uint64(100_000), snap.GPTOutputTokens)
	require.Equal(t, devin.EstimateCreditsMilli("gpt-6.3-astra", 1_000_000, 500_000, 100_000), snap.GPTCreditsMilli)
	require.Equal(t, int64(1), snap.GPTToday.Requests)
	require.Equal(t, snap.GPTCreditsMilli, snap.GPTToday.CreditsMilli)
	require.NotNil(t, snap.GPTSinceAt)

	// Lenient fallback (Aborted == false) pauses without double-counting DevinCredits (counted in recordDevinReply).
	recordDevinFallback(channelID, devin.FallbackEvent{
		APIProvider: devin.ProviderDevinCredits,
		Cooldown:    5 * time.Minute,
		Aborted:     false,
	})
	snap = GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, int64(1), snap.DevinCredits)
	require.Equal(t, int64(1), snap.Aborted)

	recordDevinReply(channelID, devin.ReplyEvent{
		Model:        "gpt-6.3-astra",
		PlanBilled:   true,
		ProviderSeen: true,
		APIProvider:  devin.ProviderDevinCredits,
	})
	recordDevinReply(channelID, devin.ReplyEvent{
		Model:        "swe-2.1",
		PlanBilled:   false,
		ProviderSeen: true,
		APIProvider:  devin.ProviderDevinCredits,
	})
	recordDevinReply(channelID, devin.ReplyEvent{
		Model:        "gpt-6.3-astra",
		PlanBilled:   true,
		ProviderSeen: false,
	})
	snap = GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, int64(2), snap.DevinCredits)
	require.Equal(t, int64(1), snap.DevinModels)
	require.Equal(t, int64(1), snap.UnknownProvider)

	// UserStatus caches plan/reset times; UntilReset account pause uses cached reset within 8d horizon.
	ClearDevinRuntimePause(channelID)
	beforeFailures := GetDevinRuntimeSnapshot(channelID).Failures
	dailyReset := uint64(time.Now().Add(4 * time.Hour).Unix())
	RecordDevinUserStatus(channelID, devin.UserStatus{
		Plan:              "Teams",
		ChatGPTPlanStatus: "active",
		DailyResetAt:      &dailyReset,
	})
	recordDevinAccountPause(channelID, devin.ClassifiedError{
		Kind:        devin.FailureRateLimited,
		Message:     "quota exhausted",
		PauseReason: devin.PauseReasonDevinQuota,
		Pause:       &devin.PauseSpec{UntilReset: true, ResetFallback: 30 * time.Minute},
	})
	snap = GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, "Teams", snap.Plan)
	require.Equal(t, "active", snap.ChatGPTPlanStatus)
	require.Equal(t, string(devin.PauseReasonDevinQuota), snap.PauseReason)
	require.NotNil(t, snap.PausedUntil)
	require.WithinDuration(t, time.Unix(int64(dailyReset), 0), *snap.PausedUntil, 2*time.Second)
	require.Equal(t, beforeFailures+1, snap.Failures)
	require.Equal(t, "quota exhausted", snap.LastError)

	// Fixed-duration AccountAccess pause overrides with 30m window once previous pause is cleared.
	ClearDevinRuntimePause(channelID)
	recordDevinAccountPause(channelID, devin.ClassifiedError{
		Kind:        devin.FailureRateLimited,
		Message:     "HTTP 403",
		PauseReason: devin.PauseReasonAccountAccess,
		Pause:       &devin.PauseSpec{Duration: 30 * time.Minute},
	})
	snap = GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, string(devin.PauseReasonAccountAccess), snap.PauseReason)
	require.WithinDuration(t, time.Now().Add(30*time.Minute), *snap.PausedUntil, 5*time.Second)
	require.Equal(t, beforeFailures+2, snap.Failures)
}

func TestDevinOutbound_FinalFrameFallbackPausesChannelAndCreditsDevin(t *testing.T) {
	ctx := context.Background()
	channelID := 99451
	ch := &Channel{
		Channel: &ent.Channel{
			ID:      channelID,
			Name:    "devin-mid-fallback",
			Type:    channel.TypeDevin,
			BaseURL: devin.DefaultBaseURL,
			Credentials: objects.ChannelCredentials{
				APIKey: "devin-session-token$midfallback",
			},
			Settings: &objects.ChannelSettings{
				Devin: &objects.ChannelDevinSettings{
					FallbackMode: string(devin.FallbackModeStrict),
				},
			},
		},
		cachedEnabledAPIKeys: []string{"devin-session-token$midfallback"},
	}
	ClearDevinRuntimePause(channelID)

	tr, err := buildDevinOutbound(ch, devin.DefaultBaseURL, nil)
	require.NoError(t, err)

	req, err := tr.TransformRequest(ctx, &llm.Request{
		Model:    "gpt-6.3-astra",
		Messages: []llm.Message{{Role: "user", Content: llm.MessageContent{Content: lo.ToPtr("hi")}}},
	})
	require.NoError(t, err)

	// Simulate Frame #1 optimistic api_provider=87, text streamed, then final frame switches to 66.
	events := []*httpclient.StreamEvent{
		{Type: "frame", Data: []byte(`{"usage":[{"api_provider":87,"model_uid":"gpt-6-3-astra-xhigh"}]}`)},
		{Type: "frame", Data: []byte(`{"text":"hello"}`)},
		{Type: "frame", Data: []byte(`{"stop_reason":0,"usage":[{"api_provider":66,"input_tokens":50,"cache_read_tokens":200,"output_tokens":10}]}`)},
		{Type: "end_stream", Data: []byte(`{}`)},
	}

	outStream, err := tr.TransformStream(ctx, req, streams.SliceStream(events))
	require.NoError(t, err)
	for outStream.Next() {
		_ = outStream.Current()
	}
	require.NoError(t, outStream.Err())
	require.NoError(t, outStream.Close())

	// Channel must now be paused for fallback and counted under DevinCredits (not ChatGPTPlan).
	require.True(t, IsDevinChannelPaused(ch.Channel, time.Now()))
	snap := GetDevinRuntimeSnapshot(channelID)
	require.Equal(t, string(devin.PauseReasonFallback), snap.PauseReason)
	require.NotNil(t, snap.LastFallback)
	require.Equal(t, devin.ProviderDevinCredits, snap.LastProvider)
	require.Equal(t, int64(1), snap.DevinCredits)
	require.Zero(t, snap.ChatGPTPlan)
	require.Zero(t, snap.GPTRequests)
	require.WithinDuration(t, time.Now().Add(devin.DefaultFallbackCooldown), *snap.PausedUntil, 5*time.Second)

	// Consecutive fallback after cooldown expires escalates backoff (2x), and a
	// subsequent ChatGPT-plan (87) success resets backoff back to 1x.
	devinRuntimeMu.Lock()
	devinRuntimes[channelID].pausedUntil = time.Now().Add(-time.Second)
	devinRuntimeMu.Unlock()
	recordDevinFallback(channelID, devin.FallbackEvent{
		InitialAPIProvider: devin.ProviderChatGPTPlan,
		APIProvider:        devin.ProviderDevinCredits,
		Cooldown:           20 * time.Minute,
	})
	snap = GetDevinRuntimeSnapshot(channelID)
	require.WithinDuration(t, time.Now().Add(40*time.Minute), *snap.PausedUntil, 5*time.Second)

	recordDevinReply(channelID, devin.ReplyEvent{
		Model:        "gpt-6.3-astra",
		PlanBilled:   true,
		ProviderSeen: true,
		APIProvider:  devin.ProviderChatGPTPlan,
	})
	devinRuntimeMu.Lock()
	devinRuntimes[channelID].pausedUntil = time.Now().Add(-time.Second)
	devinRuntimeMu.Unlock()
	recordDevinFallback(channelID, devin.FallbackEvent{
		InitialAPIProvider: devin.ProviderChatGPTPlan,
		APIProvider:        devin.ProviderDevinCredits,
		Cooldown:           20 * time.Minute,
	})
	snap = GetDevinRuntimeSnapshot(channelID)
	require.WithinDuration(t, time.Now().Add(20*time.Minute), *snap.PausedUntil, 5*time.Second)
}
