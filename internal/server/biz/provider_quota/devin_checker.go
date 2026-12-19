// 职责: 通过 Devin 网页端账单接口（api.devin.ai）查询周/日配额、重置时间、超额余额与按需花费并填入 QuotaData。
// 关联文件:
//   internal/server/biz/provider_quota/types.go
//   internal/server/biz/provider_quota/normalization.go
//   internal/server/biz/provider_quota.go
//   internal/server/biz/provider_quota_settings.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   api.devin.ai 使用 Bearer <token> 认证（不同于 server.codeium.com 的 Basic <token>-<token>），且必须拒绝 30x 重定向防止令牌外泄。
//   org_id 仅在内存缓存并以 token 的 SHA-256 摘要为键，且严格校验 ^org-[0-9a-f]{32}$ 防止路径穿越。
//   RawData 不得写入 org_id、email 或原始令牌；my-on-demand-usage 失败不得阻断主配额结果。

package provider_quota

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/llm/httpclient"
)

const (
	devinProviderType        = "devin"
	devinAPIBaseURL          = "https://api.devin.ai"
	devinQuotaRequestTimeout = 15 * time.Second
	devinOrgCacheMaxEntries  = 1024
	devinMaxResetEpochMillis = 1e15
	// devinStrictPlanUsageCap mirrors Mistral PAYG capping: in strict ChatGPT-plan mode,
	// Devin web credits are display-only and must not cause default REMOVE_ON_EXHAUSTED
	// routing to evict a channel whose linked ChatGPT plan still serves requests.
	devinStrictPlanUsageCap = 0.999
)

var (
	devinOrgCacheMu sync.Mutex
	devinOrgCache   = make(map[string]string)
)

// DevinQuotaChecker fetches Devin web quota usage (weekly/daily percentages,
// reset timestamps, overage balance, and optional on-demand spend).
type DevinQuotaChecker struct {
	httpClient *httpclient.HttpClient
	apiBaseURL string
}

// NewDevinQuotaChecker creates a DevinQuotaChecker backed by httpClient.
func NewDevinQuotaChecker(httpClient *httpclient.HttpClient) *DevinQuotaChecker {
	return &DevinQuotaChecker{
		httpClient: httpClient,
		apiBaseURL: devinAPIBaseURL,
	}
}

func devinToken(ch *ent.Channel) string {
	if ch == nil {
		return ""
	}
	for _, candidate := range ch.Credentials.GetAllAPIKeys() {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// HasDevinQuotaCredentials reports whether ch carries a Devin session token.
func HasDevinQuotaCredentials(ch *ent.Channel) bool {
	return devinToken(ch) != ""
}

// SupportsChannel reports whether this checker handles ch.
func (c *DevinQuotaChecker) SupportsChannel(ch *ent.Channel) bool {
	return ch != nil && ch.Type == channel.TypeDevin && HasDevinQuotaCredentials(ch)
}

// CheckQuota fetches Devin web billing quota for ch.
func (c *DevinQuotaChecker) CheckQuota(ctx context.Context, ch *ent.Channel) (QuotaData, error) {
	token := devinToken(ch)
	if token == "" {
		return QuotaData{}, fmt.Errorf("%w: channel has no Devin session token", ErrInvalidCredentials)
	}

	hc := c.httpClient
	if ch.Settings != nil && ch.Settings.Proxy != nil {
		hc = c.httpClient.WithProxy(ch.Settings.Proxy)
		defer hc.CloseIdleConnections()
	}
	// Never follow redirects when forwarding the session Bearer token.
	hc = hc.WithRejectRedirects()

	baseURL := strings.TrimRight(c.apiBaseURL, "/")
	if baseURL == "" {
		baseURL = devinAPIBaseURL
	}

	orgID, err := c.resolveOrgID(ctx, hc, baseURL, token)
	if err != nil {
		return QuotaData{}, err
	}

	quotaURL := baseURL + "/" + orgID + "/billing/quota/usage"
	status, quotaBody, err := devinGetJSON(ctx, hc, quotaURL, token, orgID)
	if err != nil {
		return QuotaData{}, fmt.Errorf("Devin quota request failed: %w", err)
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		evictDevinOrgID(token)
		return QuotaData{}, fmt.Errorf("%w: Devin quota API returned HTTP %d", ErrInvalidCredentials, status)
	}
	if status == http.StatusNotFound {
		evictDevinOrgID(token)
		return QuotaData{}, fmt.Errorf("Devin quota API returned HTTP %d", status)
	}
	if status != http.StatusOK {
		return QuotaData{}, fmt.Errorf("Devin quota API returned HTTP %d", status)
	}

	// On-demand spend is supplementary; errors must not fail the main quota result.
	onDemandURL := baseURL + "/" + orgID + "/billing/quota/my-on-demand-usage"
	var onDemandBody []byte
	if odStatus, body, odErr := devinGetJSON(ctx, hc, onDemandURL, token, orgID); odErr == nil && odStatus == http.StatusOK {
		onDemandBody = body
	}

	strictMode := ch.Settings == nil || ch.Settings.Devin == nil || ch.Settings.Devin.FallbackMode != "lenient"
	return parseDevinQuota(quotaBody, onDemandBody, strictMode)
}

func (c *DevinQuotaChecker) resolveOrgID(ctx context.Context, hc *httpclient.HttpClient, baseURL, token string) (string, error) {
	cacheKey := devinTokenCacheKey(token)
	devinOrgCacheMu.Lock()
	cached := devinOrgCache[cacheKey]
	devinOrgCacheMu.Unlock()
	if cached != "" {
		return cached, nil
	}

	selfURL := baseURL + "/v3/self"
	status, body, err := devinGetJSON(ctx, hc, selfURL, token, "")
	if err != nil {
		return "", fmt.Errorf("Devin profile request failed: %w", err)
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return "", fmt.Errorf("%w: Devin profile API returned HTTP %d", ErrInvalidCredentials, status)
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("Devin profile API returned HTTP %d", status)
	}

	var profile struct {
		OrgID string `json:"org_id"`
	}
	if err := json.Unmarshal(body, &profile); err != nil {
		return "", fmt.Errorf("parse Devin profile response: %w", err)
	}
	if !validDevinOrgID(profile.OrgID) {
		return "", errors.New("Devin profile response missing valid org_id")
	}

	devinOrgCacheMu.Lock()
	if len(devinOrgCache) >= devinOrgCacheMaxEntries {
		clear(devinOrgCache)
	}
	devinOrgCache[cacheKey] = profile.OrgID
	devinOrgCacheMu.Unlock()

	return profile.OrgID, nil
}

func evictDevinOrgID(token string) {
	cacheKey := devinTokenCacheKey(token)
	devinOrgCacheMu.Lock()
	delete(devinOrgCache, cacheKey)
	devinOrgCacheMu.Unlock()
}

func devinTokenCacheKey(token string) string {
	sum := sha256.Sum256([]byte("devin-org:" + token))
	return hex.EncodeToString(sum[:])
}

func validDevinOrgID(id string) bool {
	if len(id) != 36 || !strings.HasPrefix(id, "org-") {
		return false
	}
	for i := 4; i < len(id); i++ {
		b := id[i]
		isDigit := b >= '0' && b <= '9'
		isLowerHex := b >= 'a' && b <= 'f'
		if !isDigit && !isLowerHex {
			return false
		}
	}
	return true
}

func devinGetJSON(ctx context.Context, hc *httpclient.HttpClient, requestURL, token, orgID string) (int, []byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, devinQuotaRequestTimeout)
	defer cancel()

	builder := httpclient.NewRequestBuilder().
		WithMethod(http.MethodGet).
		WithURL(requestURL).
		WithBearerToken(token).
		WithHeader("Accept", "application/json").
		WithHeader("User-Agent", "")
	if orgID != "" {
		builder = builder.WithHeader("x-cog-org-id", orgID)
	}

	resp, err := hc.Do(reqCtx, builder.Build())
	if err != nil {
		if httpErr, ok := errors.AsType[*httpclient.Error](err); ok {
			return httpErr.StatusCode, httpErr.Body, nil
		}
		return 0, nil, err
	}
	return resp.StatusCode, resp.Body, nil
}

func parseDevinQuota(quotaBody, onDemandBody []byte, strictPlanOnly bool) (QuotaData, error) {
	var quota map[string]any
	if err := json.Unmarshal(quotaBody, &quota); err != nil || quota == nil {
		if err != nil {
			return QuotaData{}, fmt.Errorf("parse Devin quota response: %w", err)
		}
		return QuotaData{}, errors.New("Devin quota response is empty")
	}

	raw := map[string]any{}
	var limits []QuotaLimitStatus

	statusRank := map[string]int{"unknown": -1, "available": 0, "warning": 1, "exhausted": 2}
	overall := "unknown"
	var nextResetAt *time.Time

	addWindow := func(window string, winLen time.Duration, pct float64, resetAt *time.Time) {
		realRatio := pct / 100.0
		usageRatio := realRatio
		status := devinWindowStatus(realRatio, strictPlanOnly)
		if strictPlanOnly && usageRatio >= 1.0 {
			usageRatio = devinStrictPlanUsageCap
		}
		if statusRank[status] > statusRank[overall] {
			overall = status
		}
		if resetAt != nil && (nextResetAt == nil || resetAt.Before(*nextResetAt)) {
			t := *resetAt
			nextResetAt = &t
		}
		limits = append(limits, QuotaLimitStatus{
			Type:        QuotaLimitTypeSubscriptionCycle,
			Status:      status,
			UsageRatio:  usageRatio,
			Ready:       IsReadyStatus(status),
			NextResetAt: resetAt,
		}.WithWindow(window, winLen))
	}

	if weeklyPct, ok := devinFiniteNonNegFloat(quota["weekly_percentage"]); ok {
		raw["weekly_percentage"] = weeklyPct
		weeklyReset := parseDevinResetTime(quota["weekly_reset_at"])
		if weeklyReset != nil {
			raw["weekly_reset_at"] = weeklyReset.UTC().Format(time.RFC3339)
		}
		addWindow(QuotaWindowWeekly, 7*24*time.Hour, weeklyPct, weeklyReset)
	}

	hideDaily, _ := quota["hide_daily_quota"].(bool)
	if _, present := quota["hide_daily_quota"]; present {
		raw["hide_daily"] = hideDaily
	}

	if dailyPct, ok := devinFiniteNonNegFloat(quota["daily_percentage"]); ok {
		raw["daily_percentage"] = dailyPct
		dailyReset := parseDevinResetTime(quota["daily_reset_at"])
		if dailyReset != nil {
			raw["daily_reset_at"] = dailyReset.UTC().Format(time.RFC3339)
		}
		if !hideDaily {
			addWindow(QuotaWindowDaily, 24*time.Hour, dailyPct, dailyReset)
		}
	}

	if overage, ok := devinFiniteFloat(quota["overage_balance"]); ok {
		raw["overage_balance"] = overage
	}

	if len(onDemandBody) > 0 {
		var onDemand map[string]any
		if err := json.Unmarshal(onDemandBody, &onDemand); err == nil && onDemand != nil {
			for _, key := range []string{"amount", "on_demand_total_dollars", "dollars"} {
				if spent, ok := devinFiniteFloat(onDemand[key]); ok {
					raw["on_demand_spent"] = spent
					break
				}
			}
			if cycleStart, ok := onDemand["cycle_start"].(string); ok && strings.TrimSpace(cycleStart) != "" {
				raw["cycle_start"] = strings.TrimSpace(cycleStart)
			}
			if cycleEnd, ok := onDemand["cycle_end"].(string); ok && strings.TrimSpace(cycleEnd) != "" {
				raw["cycle_end"] = strings.TrimSpace(cycleEnd)
			}
		}
	}

	return NormalizeQuotaData(QuotaData{
		Status:       overall,
		ProviderType: devinProviderType,
		RawData:      raw,
		NextResetAt:  nextResetAt,
		Ready:        IsReadyStatus(overall),
		Limits:       limits,
	}), nil
}

func devinWindowStatus(ratio float64, strictPlanOnly bool) string {
	if !strictPlanOnly && ratio >= 1.0 {
		return "exhausted"
	}
	if ratio >= WarningThresholdRatio {
		return "warning"
	}
	return "available"
}

func devinFiniteFloat(v any) (float64, bool) {
	var f float64
	switch val := v.(type) {
	case float64:
		f = val
	case json.Number:
		parsed, err := val.Float64()
		if err != nil {
			return 0, false
		}
		f = parsed
	case string:
		parsed, err := strconv.ParseFloat(strings.TrimSpace(val), 64)
		if err != nil {
			return 0, false
		}
		f = parsed
	default:
		return 0, false
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func devinFiniteNonNegFloat(v any) (float64, bool) {
	f, ok := devinFiniteFloat(v)
	if !ok || f < 0 {
		return 0, false
	}
	return f, true
}

func parseDevinResetTime(v any) *time.Time {
	switch val := v.(type) {
	case float64:
		return devinResetFromEpoch(val)
	case json.Number:
		if f, err := val.Float64(); err == nil {
			return devinResetFromEpoch(f)
		}
		return nil
	case string:
		trimmed := strings.TrimSpace(val)
		if trimmed == "" {
			return nil
		}
		if f, err := strconv.ParseFloat(trimmed, 64); err == nil {
			return devinResetFromEpoch(f)
		}
		if t, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
			utc := t.UTC()
			return &utc
		}
		return nil
	default:
		return nil
	}
}

func devinResetFromEpoch(epoch float64) *time.Time {
	if math.IsNaN(epoch) || math.IsInf(epoch, 0) || epoch <= 0 || epoch > devinMaxResetEpochMillis {
		return nil
	}
	var t time.Time
	if epoch >= 1e12 {
		t = time.UnixMilli(int64(epoch)).UTC()
	} else {
		t = time.Unix(int64(epoch), 0).UTC()
	}
	return &t
}
