// 职责: 为 devin 渠道构建 outbound、校验 HTTPS Base URL，并维护回落/账号级暂停、令牌复核与 GPT 订阅估算统计的运行时状态。
// 关联文件:
//   internal/server/biz/channel_llm.go
//   internal/server/biz/channel.go
//   internal/server/biz/model_fetcher.go
//   internal/server/orchestrator/candidates_devin.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   devin 与既有渠道完全隔离，不复用 commandcode/codex 辅助函数。
//   收到 api_provider != 87 回落或账号级配额/权限错误时立即记录暂停，候选选择器与执行器入口双向拦截。
//   聊天接口单次 401 必须经渠道自带代理的 httpClient 调 GetUserStatus 复核后才标记 token_invalid 暂停。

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
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/transformer"
	"github.com/looplj/axonhub/llm/transformer/devin"
)

const (
	devinMaxTrustedResetHorizon = 8 * 24 * time.Hour
	devinMaxFallbackBackoff     = 6 * time.Hour
)

// DevinGPTUsage captures ChatGPT-plan GPT token and estimated credit metrics.
type DevinGPTUsage struct {
	Requests         int64  `json:"requests"`
	InputTokens      uint64 `json:"inputTokens"`
	CacheReadTokens  uint64 `json:"cacheReadTokens"`
	CacheWriteTokens uint64 `json:"cacheWriteTokens"`
	OutputTokens     uint64 `json:"outputTokens"`
	CreditsMilli     uint64 `json:"creditsMilli"`
}

// DevinRuntimeSnapshot captures per-channel fallback, pause, plan, and usage stats.
type DevinRuntimeSnapshot struct {
	PausedUntil         *time.Time    `json:"pausedUntil,omitempty"`
	PauseReason         string        `json:"pauseReason,omitempty"`
	Plan                string        `json:"plan,omitempty"`
	ChatGPTPlanStatus   string        `json:"chatgptPlanStatus,omitempty"`
	ChatGPTPlan         int64         `json:"chatgptPlan"`
	DevinCredits        int64         `json:"devinCredits"`
	OtherProvider       int64         `json:"otherProvider"`
	UnknownProvider     int64         `json:"unknownProvider"`
	DevinModels         int64         `json:"devinModels"`
	Aborted             int64         `json:"aborted"`
	Failures            int64         `json:"failures"`
	LastError           string        `json:"lastError,omitempty"`
	LastErrorAt         *time.Time    `json:"lastErrorAt,omitempty"`
	LastProvider        uint64        `json:"lastProvider"`
	LastAt              *time.Time    `json:"lastAt,omitempty"`
	LastFallback        *time.Time    `json:"lastFallbackAt,omitempty"`
	GPTRequests         int64         `json:"gptRequests"`
	GPTInputTokens      uint64        `json:"gptInputTokens"`
	GPTCacheReadTokens  uint64        `json:"gptCacheReadTokens"`
	GPTCacheWriteTokens uint64        `json:"gptCacheWriteTokens"`
	GPTOutputTokens     uint64        `json:"gptOutputTokens"`
	GPTCreditsMilli     uint64        `json:"gptCreditsMilli"`
	GPTToday            DevinGPTUsage `json:"gptToday"`
	GPTSinceAt          *time.Time    `json:"gptSinceAt,omitempty"`
}

type devinChannelRuntime struct {
	session           *devin.SessionState
	pausedUntil       time.Time
	pauseReason       string
	plan              string
	chatgptPlanStatus string
	dailyResetAt      uint64
	weeklyResetAt     uint64
	chatgptPlan       int64
	devinCredits      int64
	otherProvider     int64
	unknownProvider   int64
	devinModels       int64
	aborted           int64
	failures          int64
	lastError         string
	lastErrorAt       time.Time
	lastProvider         uint64
	lastAt               time.Time
	lastFallback         time.Time
	consecutiveFallbacks int
	gpt                  DevinGPTUsage
	gptToday          DevinGPTUsage
	gptDay            int64
	gptSinceAt        time.Time
}

var (
	devinRuntimeMu sync.Mutex
	devinRuntimes  = make(map[int]*devinChannelRuntime)
)

func beijingDay(now time.Time) int64 {
	return (now.Unix() + 8*3600) / 86400
}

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

// normalizeDevinSettings canonicalizes Devin settings before persistence so
// GraphQL never emits an empty FallbackMode string for configured channels.
func normalizeDevinSettings(settings *objects.ChannelSettings) {
	if settings == nil || settings.Devin == nil {
		return
	}
	switch strings.ToLower(strings.TrimSpace(settings.Devin.FallbackMode)) {
	case string(devin.FallbackModeLenient):
		settings.Devin.FallbackMode = string(devin.FallbackModeLenient)
	default:
		settings.Devin.FallbackMode = string(devin.FallbackModeStrict)
	}
	settings.Devin.ClientVersion = strings.TrimSpace(settings.Devin.ClientVersion)
	settings.Devin.PauseReason = strings.TrimSpace(settings.Devin.PauseReason)
}

// IsDevinChannelPaused reports whether a Devin channel is currently paused
// either manually (persisted in settings) or by runtime fallback/quota/token checks.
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
		rt.consecutiveFallbacks = 0
	}
}

// SetDevinRuntimePause pauses routing for channelID until until with the given reason.
func SetDevinRuntimePause(channelID int, until time.Time, reason string) {
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt := getOrCreateDevinRuntime(channelID)
	if reason == string(devin.PauseReasonManual) || until.After(rt.pausedUntil) {
		rt.pausedUntil = until
		rt.pauseReason = reason
	}
}

// RecordDevinUserStatus stores latest plan/status and daily/weekly reset timestamps from GetUserStatus.
func RecordDevinUserStatus(channelID int, status devin.UserStatus) {
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt := getOrCreateDevinRuntime(channelID)
	if status.Plan != "" {
		rt.plan = status.Plan
	}
	if status.ChatGPTPlanStatus != "" {
		rt.chatgptPlanStatus = status.ChatGPTPlanStatus
	}
	if status.DailyResetAt != nil && *status.DailyResetAt > 0 {
		rt.dailyResetAt = *status.DailyResetAt
	}
	if status.WeeklyResetAt != nil && *status.WeeklyResetAt > 0 {
		rt.weeklyResetAt = *status.WeeklyResetAt
	}
}

// GetDevinRuntimeSnapshot returns a copy of the runtime counters and pause status for channelID.
func GetDevinRuntimeSnapshot(channelID int) DevinRuntimeSnapshot {
	today := beijingDay(time.Now())
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt, ok := devinRuntimes[channelID]
	if !ok {
		return DevinRuntimeSnapshot{}
	}
	gptToday := rt.gptToday
	if rt.gptDay != today {
		gptToday = DevinGPTUsage{}
	}
	snap := DevinRuntimeSnapshot{
		PauseReason:         rt.pauseReason,
		Plan:                rt.plan,
		ChatGPTPlanStatus:   rt.chatgptPlanStatus,
		ChatGPTPlan:         rt.chatgptPlan,
		DevinCredits:        rt.devinCredits,
		OtherProvider:       rt.otherProvider,
		UnknownProvider:     rt.unknownProvider,
		DevinModels:         rt.devinModels,
		Aborted:             rt.aborted,
		Failures:            rt.failures,
		LastError:           rt.lastError,
		LastProvider:        rt.lastProvider,
		GPTRequests:         rt.gpt.Requests,
		GPTInputTokens:      rt.gpt.InputTokens,
		GPTCacheReadTokens:  rt.gpt.CacheReadTokens,
		GPTCacheWriteTokens: rt.gpt.CacheWriteTokens,
		GPTOutputTokens:     rt.gpt.OutputTokens,
		GPTCreditsMilli:     rt.gpt.CreditsMilli,
		GPTToday:            gptToday,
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
	if !rt.lastErrorAt.IsZero() {
		t := rt.lastErrorAt
		snap.LastErrorAt = &t
	}
	if !rt.gptSinceAt.IsZero() {
		t := rt.gptSinceAt
		snap.GPTSinceAt = &t
	}
	return snap
}

func recordDevinFallback(channelID int, ev devin.FallbackEvent) {
	now := time.Now()
	baseCooldown := ev.Cooldown
	if baseCooldown <= 0 {
		baseCooldown = devin.DefaultFallbackCooldown
	}
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt := getOrCreateDevinRuntime(channelID)
	rt.lastFallback = now
	if ev.Aborted {
		rt.aborted++
		rt.lastProvider = ev.APIProvider
		rt.lastAt = now
		if ev.APIProvider == devin.ProviderDevinCredits {
			rt.devinCredits++
		} else {
			rt.otherProvider++
		}
	}
	// Only escalate consecutive-fallback backoff when the previous cooldown has
	// expired (or on the first fallback) so concurrent in-flight replies from the
	// same burst do not over-escalate the pause window.
	if rt.consecutiveFallbacks == 0 || !rt.pausedUntil.After(now) {
		rt.consecutiveFallbacks++
	}
	cooldown := baseCooldown
	maxCooldown := max(baseCooldown, devinMaxFallbackBackoff)
	for i := 1; i < rt.consecutiveFallbacks && cooldown < maxCooldown; i++ {
		cooldown *= 2
		if cooldown > maxCooldown {
			cooldown = maxCooldown
		}
	}
	until := now.Add(cooldown)
	if until.After(rt.pausedUntil) {
		rt.pausedUntil = until
		rt.pauseReason = string(devin.PauseReasonFallback)
	}
}

func recordDevinAccountPause(channelID int, classified devin.ClassifiedError) {
	now := time.Now()
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt := getOrCreateDevinRuntime(channelID)
	rt.failures++
	rt.lastAt = now
	rt.lastErrorAt = now
	if len(classified.Message) > 300 {
		rt.lastError = classified.Message[:300]
	} else {
		rt.lastError = classified.Message
	}
	if classified.Pause == nil {
		return
	}

	var until time.Time
	if classified.Pause.UntilReset {
		resetSec := rt.dailyResetAt
		if classified.Pause.WeeklyReset {
			resetSec = rt.weeklyResetAt
		}
		if resetSec > 0 {
			cand := time.Unix(int64(resetSec), 0)
			if cand.After(now) && cand.Sub(now) <= devinMaxTrustedResetHorizon {
				until = cand
			}
		}
		if until.IsZero() {
			fallback := classified.Pause.ResetFallback
			if fallback <= 0 {
				fallback = devin.QuotaFallbackPause
			}
			until = now.Add(fallback)
		}
	} else if classified.Pause.Duration > 0 {
		until = now.Add(classified.Pause.Duration)
	}

	if until.After(rt.pausedUntil) {
		rt.pausedUntil = until
		rt.pauseReason = string(classified.PauseReason)
	}
}

func recordDevinReply(channelID int, ev devin.ReplyEvent) {
	now := time.Now()
	today := beijingDay(now)
	devinRuntimeMu.Lock()
	defer devinRuntimeMu.Unlock()
	rt := getOrCreateDevinRuntime(channelID)
	rt.lastAt = now
	if !ev.PlanBilled {
		rt.devinModels++
		return
	}
	if !ev.ProviderSeen {
		rt.unknownProvider++
		return
	}
	rt.lastProvider = ev.APIProvider
	switch ev.APIProvider {
	case devin.ProviderChatGPTPlan:
		rt.consecutiveFallbacks = 0
		rt.chatgptPlan++
		if rt.gptSinceAt.IsZero() {
			rt.gptSinceAt = now
		}
		if rt.gptDay != today {
			rt.gptDay = today
			rt.gptToday = DevinGPTUsage{}
		}
		totalInput := ev.InputTokens + ev.CacheReadTokens + ev.CacheWriteTokens
		credits := devin.EstimateCreditsMilli(ev.Model, totalInput, ev.CacheReadTokens, ev.OutputTokens)
		rt.gpt.Requests++
		rt.gpt.InputTokens += totalInput
		rt.gpt.CacheReadTokens += ev.CacheReadTokens
		rt.gpt.CacheWriteTokens += ev.CacheWriteTokens
		rt.gpt.OutputTokens += ev.OutputTokens
		rt.gpt.CreditsMilli += credits
		rt.gptToday.Requests++
		rt.gptToday.InputTokens += totalInput
		rt.gptToday.CacheReadTokens += ev.CacheReadTokens
		rt.gptToday.CacheWriteTokens += ev.CacheWriteTokens
		rt.gptToday.OutputTokens += ev.OutputTokens
		rt.gptToday.CreditsMilli += credits
	case devin.ProviderDevinCredits:
		rt.devinCredits++
	default:
		rt.otherProvider++
	}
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
	rt.failures++
	rt.lastAt = now
	rt.lastErrorAt = now
	rt.lastError = "token check: " + string(result)
	until := now.Add(dur)
	if until.After(rt.pausedUntil) {
		rt.pausedUntil = until
		rt.pauseReason = reason
	}
}

func buildDevinOutbound(ch *Channel, baseURL string, httpClient *httpclient.HttpClient) (transformer.Outbound, error) {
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
	entChannel := ch.Channel
	return devin.NewOutboundTransformerWithConfig(&devin.Config{
		BaseURL:          baseURL,
		ClientVersion:    clientVersion,
		FallbackMode:     mode,
		FallbackCooldown: cooldown,
		APIKeyProvider:   apiKeyProvider,
		SessionState:     sessionState,
		HTTPClient:       httpClient,
		IsPaused: func() bool {
			return IsDevinChannelPaused(entChannel, time.Now())
		},
		OnFallback: func(ctx context.Context, ev devin.FallbackEvent) {
			recordDevinFallback(channelID, ev)
			log.Warn(ctx, "devin channel fell back off ChatGPT plan, pausing",
				log.Int("channel_id", channelID),
				log.Int("initial_api_provider", int(ev.InitialAPIProvider)),
				log.Int("api_provider", int(ev.APIProvider)),
				log.Bool("aborted", ev.Aborted),
				log.String("cooldown", ev.Cooldown.String()),
			)
		},
		OnAccountPause: func(ctx context.Context, classified devin.ClassifiedError) {
			recordDevinAccountPause(channelID, classified)
			log.Warn(ctx, "devin channel paused after upstream account error",
				log.Int("channel_id", channelID),
				log.String("reason", string(classified.PauseReason)),
				log.String("code", classified.Code),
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
		OnUserStatus: func(_ context.Context, status devin.UserStatus) {
			RecordDevinUserStatus(channelID, status)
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
