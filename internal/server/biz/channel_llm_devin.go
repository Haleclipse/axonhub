// 职责: 为 devin 渠道构建 outbound、校验 HTTPS Base URL，并维护回落暂停/冷却与令牌复核的运行时状态。
// 关联文件:
//   internal/server/biz/channel_llm.go
//   internal/server/biz/channel.go
//   internal/server/biz/model_fetcher.go
//   internal/server/orchestrator/candidates_devin.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   devin 与既有渠道完全隔离，不复用 commandcode/codex 辅助函数。
//   收到 api_provider != 87 回落时立即记录冷却暂停，候选选择器据此跳过该渠道，防止继续消耗 Devin 额度。
//   聊天接口单次 401 必须经 GetUserStatus 复核后才标记 token_invalid 暂停，避免误伤。

package biz

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/log"
	"github.com/looplj/axonhub/llm/transformer"
	"github.com/looplj/axonhub/llm/transformer/devin"
)

// DevinRuntimeSnapshot captures per-channel fallback & pause stats for diagnostics and quota UI.
type DevinRuntimeSnapshot struct {
	PausedUntil         *time.Time `json:"pausedUntil,omitempty"`
	PauseReason         string     `json:"pauseReason,omitempty"`
	ChatGPTPlan         int64      `json:"chatgptPlan"`
	DevinCredits        int64      `json:"devinCredits"`
	OtherProvider       int64      `json:"otherProvider"`
	Aborted             int64      `json:"aborted"`
	LastProvider        uint64     `json:"lastProvider"`
	LastAt              *time.Time `json:"lastAt,omitempty"`
	LastFallback        *time.Time `json:"lastFallbackAt,omitempty"`
	GPTRequests         int64      `json:"gptRequests"`
	GPTInputTokens      uint64     `json:"gptInputTokens"`
	GPTCacheReadTokens  uint64     `json:"gptCacheReadTokens"`
	GPTCacheWriteTokens uint64     `json:"gptCacheWriteTokens"`
	GPTOutputTokens     uint64     `json:"gptOutputTokens"`
	GPTCreditsMilli     uint64     `json:"gptCreditsMilli"`
	GPTSinceAt          *time.Time `json:"gptSinceAt,omitempty"`
}

type devinChannelRuntime struct {
	session             *devin.SessionState
	pausedUntil         time.Time
	pauseReason         string
	chatgptPlan         int64
	devinCredits        int64
	otherProvider       int64
	aborted             int64
	lastProvider        uint64
	lastAt              time.Time
	lastFallback        time.Time
	gptRequests         int64
	gptInputTokens      uint64
	gptCacheReadTokens  uint64
	gptCacheWriteTokens uint64
	gptOutputTokens     uint64
	gptCreditsMilli     uint64
	gptSinceAt          time.Time
}

var (
	devinRuntimeMu sync.Mutex
	devinRuntimes  = make(map[int]*devinChannelRuntime)
)

func getOrCreateDevinRuntime(channelID int) *devinChannelRuntime {
	rt, ok := devinRuntimes[channelID]
	if !ok {
		rt = &devinChannelRuntime{session: devin.NewSessionState()}
		devinRuntimes[channelID] = rt
	}
	return rt
}

// validateDevinBaseURL keeps the Devin session token on HTTPS.
func validateDevinBaseURL(rawURL string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil
	}
	trimmed, _ = strings.CutSuffix(trimmed, "##")
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return fmt.Errorf("Devin base URL must use HTTPS")
	}
	return nil
}

// IsDevinChannelPaused reports whether a Devin channel is currently paused
// either manually (persisted in settings) or by runtime fallback/token checks.
func IsDevinChannelPaused(ch *ent.Channel, now time.Time) bool {
	if ch == nil {
		return false
	}
	if ch.Settings != nil && ch.Settings.Devin != nil && ch.Settings.Devin.PausedUntil != nil {
		if ch.Settings.Devin.PausedUntil.After(now) {
			return true
		}
	}
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt, ok := devinRuntimes[ch.ID]
	if !ok {
		return false
	}
	return !rt.pausedUntil.IsZero() && rt.pausedUntil.After(now)
}

// ClearDevinRuntimePause clears any runtime pause for channelID (used when operator resumes manually).
func ClearDevinRuntimePause(channelID int) {
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	if rt, ok := devinRuntimes[channelID]; ok {
		rt.pausedUntil = time.Time{}
		rt.pauseReason = ""
	}
}

// GetDevinRuntimeSnapshot returns a copy of the runtime counters and pause status for channelID.
func GetDevinRuntimeSnapshot(channelID int) DevinRuntimeSnapshot {
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt, ok := devinRuntimes[channelID]
	if !ok {
		return DevinRuntimeSnapshot{}
	}
	snap := DevinRuntimeSnapshot{
		PauseReason:         rt.pauseReason,
		ChatGPTPlan:         rt.chatgptPlan,
		DevinCredits:        rt.devinCredits,
		OtherProvider:       rt.otherProvider,
		Aborted:             rt.aborted,
		LastProvider:        rt.lastProvider,
		GPTRequests:         rt.gptRequests,
		GPTInputTokens:      rt.gptInputTokens,
		GPTCacheReadTokens:  rt.gptCacheReadTokens,
		GPTCacheWriteTokens: rt.gptCacheWriteTokens,
		GPTOutputTokens:     rt.gptOutputTokens,
		GPTCreditsMilli:     rt.gptCreditsMilli,
	}
	if !rt.pausedUntil.IsZero() {
		t := rt.pausedUntil
		snap.PausedUntil = &t
	}
	if !rt.lastAt.IsZero() {
		t := rt.lastAt
		snap.LastAt = &t
	}
	if !rt.lastFallback.IsZero() {
		t := rt.lastFallback
		snap.LastFallback = &t
	}
	if !rt.gptSinceAt.IsZero() {
		t := rt.gptSinceAt
		snap.GPTSinceAt = &t
	}
	return snap
}

func recordDevinFallback(channelID int, ev devin.FallbackEvent) {
	now := time.Now()
	cooldown := ev.Cooldown
	if cooldown <= 0 {
		cooldown = devin.DefaultFallbackCooldown
	}
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt := getOrCreateDevinRuntime(channelID)
	rt.lastProvider = ev.APIProvider
	rt.lastAt = now
	rt.lastFallback = now
	if ev.APIProvider == devin.ProviderDevinCredits {
		rt.devinCredits++
	} else {
		rt.otherProvider++
	}
	if ev.Aborted {
		rt.aborted++
	}
	until := now.Add(cooldown)
	if until.After(rt.pausedUntil) {
		rt.pausedUntil = until
		rt.pauseReason = string(devin.PauseReasonFallback)
	}
}

func recordDevinReply(channelID int, ev devin.ReplyEvent) {
	now := time.Now()
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt := getOrCreateDevinRuntime(channelID)
	rt.lastAt = now
	if ev.ProviderSeen {
		rt.lastProvider = ev.APIProvider
		if ev.PlanBilled && ev.APIProvider == devin.ProviderChatGPTPlan {
			rt.chatgptPlan++
			if rt.gptSinceAt.IsZero() {
				rt.gptSinceAt = now
			}
			totalInput := ev.InputTokens + ev.CacheReadTokens + ev.CacheWriteTokens
			rt.gptRequests++
			rt.gptInputTokens += totalInput
			rt.gptCacheReadTokens += ev.CacheReadTokens
			rt.gptCacheWriteTokens += ev.CacheWriteTokens
			rt.gptOutputTokens += ev.OutputTokens
			rt.gptCreditsMilli += devin.EstimateCreditsMilli(ev.Model, totalInput, ev.CacheReadTokens, ev.OutputTokens)
		}
	}
}

// SetDevinRuntimePause pauses routing for channelID until until with the given reason.
func SetDevinRuntimePause(channelID int, until time.Time, reason string) {
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt := getOrCreateDevinRuntime(channelID)
	rt.pausedUntil = until
	rt.pauseReason = reason
}

func recordDevinTokenCheck(channelID int, result devin.TokenCheckResult) {
	now := time.Now()
	var dur time.Duration
	reason := string(devin.PauseReasonToken)
	switch result {
	case devin.TokenCheckInvalid:
		dur = 24 * time.Hour
		reason = "token_invalid"
	case devin.TokenCheckValid:
		dur = devin.TokenValidPause
	default:
		dur = devin.TokenSuspectPause
	}
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt := getOrCreateDevinRuntime(channelID)
	until := now.Add(dur)
	if until.After(rt.pausedUntil) {
		rt.pausedUntil = until
		rt.pauseReason = reason
	}
}

func buildDevinOutbound(ch *Channel, baseURL string) (transformer.Outbound, error) {
	apiKeyProvider, err := getAPIKeyProvider(ch)
	if err != nil {
		return nil, err
	}

	var (
		clientVersion string
		mode          = devin.FallbackModeStrict
		cooldown      = devin.DefaultFallbackCooldown
	)
	if ch.Settings != nil && ch.Settings.Devin != nil {
		ds := ch.Settings.Devin
		clientVersion = ds.ClientVersion
		if ds.FallbackMode == string(devin.FallbackModeLenient) {
			mode = devin.FallbackModeLenient
		}
		if ds.FallbackCooldownMinutes != nil && *ds.FallbackCooldownMinutes > 0 {
			mins := *ds.FallbackCooldownMinutes
			if mins > 1440 {
				mins = 1440
			}
			cooldown = time.Duration(mins) * time.Minute
		}
	}

	devinRuntimeMu.Lock()
	rt := getOrCreateDevinRuntime(ch.ID)
	sessionState := rt.session
	devinRuntimeMu.Unlock()

	channelID := ch.ID
	return devin.NewOutboundTransformerWithConfig(&devin.Config{
		BaseURL:          baseURL,
		ClientVersion:    clientVersion,
		FallbackMode:     mode,
		FallbackCooldown: cooldown,
		APIKeyProvider:   apiKeyProvider,
		SessionState:     sessionState,
		OnFallback: func(ctx context.Context, ev devin.FallbackEvent) {
			recordDevinFallback(channelID, ev)
			log.Warn(ctx, "devin channel fell back off ChatGPT plan, pausing",
				log.Int("channel_id", channelID),
				log.Int("api_provider", int(ev.APIProvider)),
				log.Bool("aborted", ev.Aborted),
				log.String("cooldown", ev.Cooldown.String()),
			)
		},
		OnTokenVerified: func(ctx context.Context, result devin.TokenCheckResult, err error) {
			recordDevinTokenCheck(channelID, result)
			log.Warn(ctx, "devin token verification completed after 401",
				log.Int("channel_id", channelID),
				log.String("result", string(result)),
				log.Cause(err),
			)
		},
		OnReply: func(_ context.Context, ev devin.ReplyEvent) {
			recordDevinReply(channelID, ev)
		},
	})
}

func devinBuiltInModels() []ModelIdentify {
	out := make([]ModelIdentify, len(devin.Models))
	for i, id := range devin.Models {
		out[i] = ModelIdentify{ID: id}
	}
	return out
}
