package biz

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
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
	require.NotNil(t, snap.GPTSinceAt)
}
