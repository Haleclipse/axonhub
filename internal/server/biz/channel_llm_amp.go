// 职责: 为 amp 渠道构建 outbound transformer、校验 HTTPS Base URL、归一化配置、解析凭证并管理可选的付费额度回落暂停状态与会话池。
// 关联文件:
//   internal/server/biz/channel_llm.go
//   internal/server/biz/channel.go
//   internal/server/biz/channel_settings.go
//   internal/server/biz/model_fetcher.go
//   internal/server/orchestrator/candidates_amp.go
//   llm/transformer/amp/outbound.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
//   .agents/rules/biz-services.md
// 注意事项:
//   Amp 凭证支持 OAuth JSON、Amp CLI secrets.json、静态 sgamp_* API Key 与原始 WorkOS refresh_token，
//   刷新旋转后的新令牌通过 svc.onTokenRefreshed(c) 原子落库。
//   订阅回落保护默认关闭（用户显式开启开关时才在消耗 Amp Paid Credits 后进入冷却暂停）。

package biz

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/samber/lo"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/log"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/oauth"
	"github.com/looplj/axonhub/llm/transformer"
	"github.com/looplj/axonhub/llm/transformer/amp"
)

type ampChannelRuntime struct {
	pool        *amp.ThreadPool
	pausedUntil time.Time
	pauseReason string
}

var (
	ampRuntimeMu sync.Mutex
	ampRuntimes  = make(map[int]*ampChannelRuntime)
)

func getOrCreateAmpRuntime(channelID int) *ampChannelRuntime {
	rt, ok := ampRuntimes[channelID]
	if !ok {
		rt = &ampChannelRuntime{
			pool: amp.NewThreadPool(),
		}
		ampRuntimes[channelID] = rt
	}
	return rt
}

// validateAmpBaseURL enforces HTTPS for Amp channel base URLs so OAuth tokens never traverse plaintext HTTP.
func validateAmpBaseURL(rawURL string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return fmt.Errorf("Amp base URL must use HTTPS")
	}
	return nil
}

// normalizeAmpSettings applies clean defaults and trims string fields before persisting ChannelAmpSettings.
func normalizeAmpSettings(settings *objects.ChannelSettings) {
	if settings == nil || settings.Amp == nil {
		return
	}
	settings.Amp.Hostname = strings.TrimSpace(settings.Amp.Hostname)
	settings.Amp.WorkspaceBase = strings.TrimSpace(settings.Amp.WorkspaceBase)
	settings.Amp.ClientVersion = strings.TrimSpace(settings.Amp.ClientVersion)
	if settings.Amp.FallbackCooldownMinutes != nil && *settings.Amp.FallbackCooldownMinutes <= 0 {
		settings.Amp.FallbackCooldownMinutes = nil
	}
}

// IsAmpChannelPaused reports whether an Amp channel is currently paused by paid-credit fallback protection.
func IsAmpChannelPaused(ch *ent.Channel, now time.Time) bool {
	if ch == nil {
		return false
	}
	if ch.Settings == nil || ch.Settings.Amp == nil || !lo.FromPtr(ch.Settings.Amp.PreventPaidCreditFallback) {
		return false
	}
	ampRuntimeMu.Lock()
	defer ampRuntimeMu.Unlock()
	rt, ok := ampRuntimes[ch.ID]
	if !ok {
		return false
	}
	return !rt.pausedUntil.IsZero() && rt.pausedUntil.After(now)
}

// SetAmpRuntimePause pauses an Amp channel until until with the given reason.
func SetAmpRuntimePause(channelID int, until time.Time, reason string) {
	ampRuntimeMu.Lock()
	defer ampRuntimeMu.Unlock()
	rt := getOrCreateAmpRuntime(channelID)
	if until.After(rt.pausedUntil) {
		rt.pausedUntil = until
		rt.pauseReason = reason
	}
}

// ClearAmpRuntimePause clears any runtime pause for channelID.
func ClearAmpRuntimePause(channelID int) {
	ampRuntimeMu.Lock()
	defer ampRuntimeMu.Unlock()
	if rt, ok := ampRuntimes[channelID]; ok {
		rt.pausedUntil = time.Time{}
		rt.pauseReason = ""
	}
}

func resolveAmpCredentials(c *ent.Channel, overrideAPIKey, baseURL string) (*oauth.OAuthCredentials, bool, error) {
	if trimmed := strings.TrimSpace(overrideAPIKey); trimmed != "" {
		return amp.ParseCredentials(trimmed, baseURL)
	}
	if c == nil {
		return nil, false, fmt.Errorf("amp channel is nil")
	}
	if c.Credentials.OAuth != nil && (strings.TrimSpace(c.Credentials.OAuth.AccessToken) != "" || strings.TrimSpace(c.Credentials.OAuth.RefreshToken) != "") {
		cp := *c.Credentials.OAuth
		return &cp, false, nil
	}
	if raw := strings.TrimSpace(c.Credentials.APIKey); raw != "" {
		return amp.ParseCredentials(raw, baseURL)
	}
	for _, k := range c.Credentials.APIKeys {
		if trimmed := strings.TrimSpace(k); trimmed != "" {
			return amp.ParseCredentials(trimmed, baseURL)
		}
	}
	return nil, false, fmt.Errorf("amp channel %s has no credentials configured", c.Name)
}

func (svc *ChannelService) buildAmpOutbound(c *ent.Channel, ch *Channel, baseURL string, httpClient *httpclient.HttpClient) (transformer.Outbound, error) {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = amp.DefaultBaseURL
	}
	creds, staticKey, err := resolveAmpCredentials(c, ch.apiKeyOverride, baseURL)
	if err != nil {
		return nil, err
	}

	var (
		hostname        = amp.DefaultHostname
		workspaceBase   = amp.DefaultWorkspaceBase
		clientVersion   = amp.DefaultCLIVersion
		preventFallback = false
		cooldownMinutes = amp.DefaultFallbackCooldownMinutes
		includeCostInfo = true
		includeCtx      = false
	)
	if c.Settings != nil && c.Settings.Amp != nil {
		s := c.Settings.Amp
		if strings.TrimSpace(s.Hostname) != "" {
			hostname = strings.TrimSpace(s.Hostname)
		}
		if strings.TrimSpace(s.WorkspaceBase) != "" {
			workspaceBase = strings.TrimSpace(s.WorkspaceBase)
		}
		if strings.TrimSpace(s.ClientVersion) != "" {
			clientVersion = strings.TrimSpace(s.ClientVersion)
		}
		if s.PreventPaidCreditFallback != nil {
			preventFallback = *s.PreventPaidCreditFallback
		}
		if s.FallbackCooldownMinutes != nil && *s.FallbackCooldownMinutes > 0 {
			cooldownMinutes = *s.FallbackCooldownMinutes
		}
		if s.IncludeCostInfo != nil {
			includeCostInfo = *s.IncludeCostInfo
		}
		if s.IncludeContextAnalysis != nil {
			includeCtx = *s.IncludeContextAnalysis
		}
	}

	var (
		onRefreshed       func(context.Context, *oauth.OAuthCredentials) error
		reloadCredentials func(context.Context) (*oauth.OAuthCredentials, error)
	)
	if !staticKey && c.ID > 0 && ch.apiKeyOverride == "" {
		onRefreshed = svc.onTokenRefreshed(c)
		reloadCredentials = svc.ampReloadCredentials(c.ID, baseURL)
	}

	tokenProvider, err := amp.NewTokenProvider(amp.TokenProviderParams{
		BaseURL:           baseURL,
		ClientVersion:     clientVersion,
		Hostname:          hostname,
		Credentials:       creds,
		StaticKey:         staticKey,
		HTTPClient:        httpClient,
		OnRefreshed:       onRefreshed,
		ReloadCredentials: reloadCredentials,
	})
	if err != nil {
		return nil, err
	}

	var pool *amp.ThreadPool
	channelID := c.ID
	if channelID > 0 {
		ampRuntimeMu.Lock()
		pool = getOrCreateAmpRuntime(channelID).pool
		ampRuntimeMu.Unlock()
	} else {
		pool = amp.NewThreadPool()
	}

	return amp.NewOutboundTransformerWithConfig(&amp.Config{
		BaseURL:                   baseURL,
		ClientVersion:             clientVersion,
		Hostname:                  hostname,
		WorkspaceBase:             workspaceBase,
		TokenProvider:             tokenProvider,
		HTTPClient:                httpClient,
		ThreadPool:                pool,
		PreventPaidCreditFallback: preventFallback,
		IncludeCostInfo:           includeCostInfo,
		IncludeContextAnalysis:    includeCtx,
		IsPaused: func() bool {
			if channelID <= 0 {
				return false
			}
			return IsAmpChannelPaused(c, time.Now())
		},
		OnPaidCreditFallback: func(ctx context.Context, ev amp.PaidCreditFallbackEvent) {
			if channelID <= 0 || !preventFallback {
				return
			}
			until := time.Now().Add(time.Duration(cooldownMinutes) * time.Minute)
			SetAmpRuntimePause(channelID, until, amp.PauseReasonPaidCreditFallback)
			log.Warn(ctx, "Amp channel paused due to paid-credit fallback protection",
				log.Int("channel_id", channelID),
				log.String("thread_id", ev.ThreadID),
				log.String("model", ev.Model),
				log.String("billing_route", ev.BillingRoute),
				log.Int("cooldown_minutes", cooldownMinutes),
			)
		},
	})
}

func (svc *ChannelService) ampReloadCredentials(channelID int, baseURL string) func(context.Context) (*oauth.OAuthCredentials, error) {
	return func(ctx context.Context) (*oauth.OAuthCredentials, error) {
		if svc == nil || channelID <= 0 {
			return nil, nil
		}
		latest, err := authz.RunAsHost(ctx, svc.entFromContext(ctx), "channel-reload-amp-credentials", func(hostCtx context.Context) (*ent.Channel, error) {
			return svc.entFromContext(hostCtx).Channel.Get(hostCtx, channelID)
		})
		if err != nil {
			return nil, err
		}
		creds, isStatic, err := resolveAmpCredentials(latest, "", baseURL)
		if err != nil || isStatic {
			return nil, err
		}
		return creds, nil
	}
}

func ampBuiltInModels() []ModelIdentify {
	ids := amp.BuiltInDefaultModels()
	out := make([]ModelIdentify, 0, len(ids))
	for _, id := range ids {
		out = append(out, ModelIdentify{ID: id})
	}
	return out
}

func (f *ModelFetcher) fetchAmpModels(ctx context.Context, rawBaseURL, apiKey string, useSavedPersistence bool, savedChannel *ent.Channel, httpClient *httpclient.HttpClient) *FetchModelsResult {
	baseURL := strings.TrimSpace(rawBaseURL)
	if baseURL == "" {
		baseURL = amp.DefaultBaseURL
	}
	if err := validateAmpBaseURL(baseURL); err != nil {
		return &FetchModelsResult{
			Models: []ModelIdentify{},
			Error:  lo.ToPtr(err.Error()),
		}
	}

	rawCred := strings.TrimSpace(apiKey)
	creds, staticKey, err := resolveAmpCredentials(savedChannel, rawCred, baseURL)
	if err != nil {
		// Fall back to curated defaults if no credentials have been supplied yet.
		return &FetchModelsResult{Models: ampBuiltInModels()}
	}

	var (
		onRefreshed       func(context.Context, *oauth.OAuthCredentials) error
		reloadCredentials func(context.Context) (*oauth.OAuthCredentials, error)
	)
	if !staticKey && useSavedPersistence && savedChannel != nil && f.channelService != nil {
		onRefreshed = f.channelService.onTokenRefreshed(savedChannel)
		reloadCredentials = f.channelService.ampReloadCredentials(savedChannel.ID, baseURL)
	}

	tp, err := amp.NewTokenProvider(amp.TokenProviderParams{
		BaseURL:           baseURL,
		Credentials:       creds,
		StaticKey:         staticKey,
		HTTPClient:        httpClient,
		OnRefreshed:       onRefreshed,
		ReloadCredentials: reloadCredentials,
	})
	if err != nil {
		return &FetchModelsResult{
			Models: ampBuiltInModels(),
			Error:  lo.ToPtr(err.Error()),
		}
	}

	client := amp.NewClient(tp, httpClient)
	ids, err := client.FetchModels(ctx)
	if err != nil || len(ids) == 0 {
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		if errMsg != "" {
			return &FetchModelsResult{
				Models: ampBuiltInModels(),
				Error:  lo.ToPtr(errMsg),
			}
		}
		return &FetchModelsResult{Models: ampBuiltInModels()}
	}

	models := make([]ModelIdentify, 0, len(ids))
	for _, id := range ids {
		models = append(models, ModelIdentify{ID: id})
	}
	return &FetchModelsResult{Models: models}
}
