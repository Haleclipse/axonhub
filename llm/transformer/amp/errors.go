// 职责: 解析并分类 Amp threadActor 返回的 error_set / error 协议错误，提供精准 HTTP 状态码映射、提供商族识别与订阅配额熔断元数据。
// 关联文件:
//   llm/transformer/amp/constants.go
//   llm/transformer/amp/session.go
//   llm/transformer/amp/outbound.go
//   llm/transformer/amp/stream.go
//   llm/transformer/amp/aggregate.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   Amp 实际下发的 error_set.error.modelProvider 与 upstreamProvider 为结构化对象（而非纯字符串），
//   同时兼容旧测试或简化响应中的字符串形态，防止反序列化失败退化为无结构 502 错误。
//   命中订阅配额耗尽（如 subscription_sharing_usage_limit_exceeded / quota-exhausted）时必须映射为 429 并标记 NonRetryable，
//   阻断编排层与下游重试风暴。

package amp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// PauseReasonSubscriptionQuota records that a linked subscription provider (e.g. ChatGPT/Claude)
	// reached its usage/sharing limit on Amp.
	PauseReasonSubscriptionQuota = "subscription_quota_exhausted"

	// PauseReasonInsufficientCredits records that Amp workspace/account credits are exhausted.
	PauseReasonInsufficientCredits = "insufficient_credits"

	// PauseReasonProviderAuth records that the upstream subscription or Amp authorization failed.
	PauseReasonProviderAuth = "provider_auth_error"

	// DefaultSubscriptionQuotaCooldownMinutes is the default runtime pause when Amp reports
	// subscription quota exhaustion without an explicit retryAfter timestamp.
	DefaultSubscriptionQuotaCooldownMinutes = 30

	// DefaultProviderAuthCooldownMinutes is the default runtime pause when a linked provider auth fails.
	DefaultProviderAuthCooldownMinutes = 10

	maxTrustedRetryAfterHorizon = 24 * time.Hour
	maxTransientAutoRetryWait   = 60 * time.Second
)

// ErrorModelProvider matches Amp's $se schema for error_set.error.modelProvider
// while remaining backwards-compatible with plain string values.
type ErrorModelProvider struct {
	Kind            string          `json:"kind,omitempty"`
	ConnectionID    string          `json:"connectionID,omitempty"`
	ConnectionName  string          `json:"connectionName,omitempty"`
	ConnectionType  string          `json:"connectionType,omitempty"`
	ModelID         string          `json:"modelID,omitempty"`
	ProviderModelID string          `json:"providerModelID,omitempty"`
	ReasonCode      string          `json:"reasonCode,omitempty"`
	RetryAfter      json.RawMessage `json:"retryAfter,omitempty"`
	ResumeScheduled bool            `json:"resumeScheduled,omitempty"`
}

func (p *ErrorModelProvider) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		p.ConnectionType = s
		return nil
	}
	type alias ErrorModelProvider
	var a alias
	if err := json.Unmarshal(trimmed, &a); err != nil {
		return err
	}
	*p = ErrorModelProvider(a)
	return nil
}

func (p *ErrorModelProvider) Label() string {
	if p == nil {
		return ""
	}
	if p.ConnectionType != "" {
		return p.ConnectionType
	}
	if p.ConnectionName != "" {
		return p.ConnectionName
	}
	return p.ModelID
}

// ErrorUpstreamProvider matches Amp's GOt schema for error_set.error.upstreamProvider
// while remaining backwards-compatible with plain string values.
type ErrorUpstreamProvider struct {
	Kind        string `json:"kind,omitempty"`
	Provider    string `json:"provider,omitempty"`
	DisplayName string `json:"displayName,omitempty"`
}

func (u *ErrorUpstreamProvider) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		u.Provider = s
		return nil
	}
	type alias ErrorUpstreamProvider
	var a alias
	if err := json.Unmarshal(trimmed, &a); err != nil {
		return err
	}
	*u = ErrorUpstreamProvider(a)
	return nil
}

func (u *ErrorUpstreamProvider) Label() string {
	if u == nil {
		return ""
	}
	if u.Provider != "" {
		return u.Provider
	}
	return u.DisplayName
}

// ErrorDetails matches Amp's Jw schema for error_set.error.details (e.g. subscription-no-usage).
type ErrorDetails struct {
	Kind            string `json:"kind,omitempty"`
	Plan            string `json:"plan,omitempty"`
	PlanName        string `json:"planName,omitempty"`
	WorkspaceCapped bool   `json:"workspaceCapped,omitempty"`
}

func (d *ErrorDetails) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] != '{' {
		return nil
	}
	type alias ErrorDetails
	var a alias
	if err := json.Unmarshal(trimmed, &a); err != nil {
		return nil
	}
	*d = ErrorDetails(a)
	return nil
}

// ActorError represents a classified error emitted by an Amp threadActor.
type ActorError struct {
	Code             string
	Message          string
	StatusCode       int
	ErrorType        string
	ProviderFamily   string
	PauseReason      string
	RetryAfter       time.Time
	NonRetryable     bool
	ModelProvider    *ErrorModelProvider
	UpstreamProvider *ErrorUpstreamProvider
}

func (e *ActorError) Error() string {
	if e == nil {
		return ""
	}
	mp := e.ModelProvider.Label()
	up := e.UpstreamProvider.Label()
	switch {
	case e.Code != "" && (mp != "" || up != ""):
		return fmt.Sprintf("amp actor error [%s] (provider=%s/%s): %s", e.Code, mp, up, e.Message)
	case e.Code != "":
		return fmt.Sprintf("amp actor error [%s]: %s", e.Code, e.Message)
	default:
		return fmt.Sprintf("amp actor error: %s", e.Message)
	}
}

// SubscriptionErrorEvent describes a fatal subscription/provider error observed during an Amp turn.
type SubscriptionErrorEvent struct {
	ThreadID       string
	Model          string
	ProviderFamily string
	Code           string
	Message        string
	StatusCode     int
	PauseReason    string
	RetryAfter     time.Time
}

// ModelProviderFamily normalizes an Amp model ID, connectionType, or provider name into
// a coarse subscription provider family ("openai", "anthropic", "google", or "").
func ModelProviderFamily(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	if prefix, _, ok := strings.Cut(s, "/"); ok {
		s = prefix
	}
	switch {
	case strings.Contains(s, "openai") || strings.Contains(s, "chatgpt") || strings.Contains(s, "codex") ||
		strings.HasPrefix(s, "gpt-") || strings.HasPrefix(s, "o1") || strings.HasPrefix(s, "o3") || strings.HasPrefix(s, "o4"):
		return "openai"
	case strings.Contains(s, "anthropic") || strings.Contains(s, "claude"):
		return "anthropic"
	case strings.Contains(s, "google") || strings.Contains(s, "gemini"):
		return "google"
	case strings.Contains(s, "copilot"):
		return "copilot"
	default:
		return ""
	}
}

// IsNonRetryableCode reports whether an error code emitted by the Amp transformer indicates
// a terminal provider/subscription/quota condition that must NOT trigger same-channel retries.
func IsNonRetryableCode(code string) bool {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "model_provider_error",
		"subscription_sharing_usage_limit_exceeded",
		"quota_exhausted",
		"quota-exhausted",
		"usage_limit_exceeded",
		"usage-limit-exceeded",
		"subscription-no-usage",
		"subscription_quota_exhausted",
		"insufficient_credits",
		"insufficient-credits",
		"minimum-balance-required",
		"paid_credit_fallback",
		"provider_auth_error",
		"access_denied",
		"authorization_expired":
		return true
	default:
		return false
	}
}

func inferProviderFamilyFromError(mp *ErrorModelProvider, up *ErrorUpstreamProvider, msg string) string {
	if mp != nil {
		if f := ModelProviderFamily(mp.ConnectionType); f != "" {
			return f
		}
		if f := ModelProviderFamily(mp.ModelID); f != "" {
			return f
		}
		if f := ModelProviderFamily(mp.ConnectionName); f != "" {
			return f
		}
	}
	if up != nil {
		if f := ModelProviderFamily(up.Provider); f != "" {
			return f
		}
		if f := ModelProviderFamily(up.DisplayName); f != "" {
			return f
		}
	}
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "chatgpt") || strings.Contains(lower, "openai") || strings.Contains(lower, "codex"):
		return "openai"
	case strings.Contains(lower, "claude") || strings.Contains(lower, "anthropic"):
		return "anthropic"
	case strings.Contains(lower, "gemini") || strings.Contains(lower, "google ai"):
		return "google"
	default:
		return ""
	}
}

func parseFlexibleTimestamp(raw json.RawMessage, now time.Time) time.Time {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return time.Time{}
	}
	var num float64
	if err := json.Unmarshal(trimmed, &num); err == nil && num > 0 {
		switch {
		case num >= 1e12:
			return time.UnixMilli(int64(num))
		case num >= 1e9:
			return time.Unix(int64(num), 0)
		default:
			return now.Add(time.Duration(num * float64(time.Second)))
		}
	}
	var str string
	if err := json.Unmarshal(trimmed, &str); err == nil {
		str = strings.TrimSpace(str)
		if str == "" {
			return time.Time{}
		}
		if ts, err := time.Parse(time.RFC3339Nano, str); err == nil {
			return ts
		}
		if ts, err := time.Parse(time.RFC3339, str); err == nil {
			return ts
		}
		if v, err := strconv.ParseFloat(str, 64); err == nil && v > 0 {
			switch {
			case v >= 1e12:
				return time.UnixMilli(int64(v))
			case v >= 1e9:
				return time.Unix(int64(v), 0)
			default:
				return now.Add(time.Duration(v * float64(time.Second)))
			}
		}
	}
	return time.Time{}
}

func clampRetryAfter(ts, now time.Time) time.Time {
	if ts.IsZero() || !ts.After(now) {
		return time.Time{}
	}
	if ts.Sub(now) > maxTrustedRetryAfterHorizon {
		return now.Add(maxTrustedRetryAfterHorizon)
	}
	return ts
}

func classifyErrorSet(es *ErrorSetEvent, now time.Time) *ActorError {
	code := strings.TrimSpace(es.Error.Code)
	msg := strings.TrimSpace(es.Error.Message)
	mp := es.Error.ModelProvider
	up := es.Error.UpstreamProvider
	details := es.Error.Details

	retryAfter := clampRetryAfter(parseFlexibleTimestamp(es.Error.RetryAt, now), now)
	if mp != nil {
		if mpRetry := clampRetryAfter(parseFlexibleTimestamp(mp.RetryAfter, now), now); !mpRetry.IsZero() {
			retryAfter = mpRetry
		}
	}

	ae := &ActorError{
		Code:             code,
		Message:          msg,
		StatusCode:       http.StatusBadGateway,
		ErrorType:        "upstream_error",
		ProviderFamily:   inferProviderFamilyFromError(mp, up, msg),
		RetryAfter:       retryAfter,
		ModelProvider:    mp,
		UpstreamProvider: up,
	}

	lowerCode := strings.ToLower(code)
	lowerMsg := strings.ToLower(msg)
	reasonCode := ""
	if mp != nil {
		reasonCode = strings.ToLower(strings.TrimSpace(mp.ReasonCode))
	}
	detailsKind := ""
	if details != nil {
		detailsKind = strings.ToLower(strings.TrimSpace(details.Kind))
	}

	// 1. Subscription / linked-provider quota or usage limit exhausted (e.g. ChatGPT Subscription Sharing limit).
	isSubQuota := reasonCode == "quota-exhausted" ||
		detailsKind == "subscription-no-usage" ||
		strings.Contains(lowerMsg, "subscription_sharing_usage_limit_exceeded") ||
		strings.Contains(lowerMsg, "subscription sharing usage limit") ||
		strings.Contains(lowerMsg, "usage_limit_exceeded") ||
		strings.Contains(lowerCode, "usage_limit_exceeded") ||
		strings.Contains(lowerCode, "usage-limit-exceeded") ||
		strings.Contains(lowerMsg, "quota_exhausted") ||
		strings.Contains(lowerMsg, "quota exceeded") ||
		strings.Contains(lowerMsg, "insufficient_quota") ||
		(strings.Contains(lowerMsg, "usage limit") && (strings.Contains(lowerMsg, "subscription") || strings.Contains(lowerMsg, "chatgpt") || strings.Contains(lowerMsg, "claude") || strings.Contains(lowerMsg, "reset") || strings.Contains(lowerMsg, "plan")))

	if isSubQuota {
		ae.StatusCode = http.StatusTooManyRequests
		ae.ErrorType = "rate_limit_error"
		ae.PauseReason = PauseReasonSubscriptionQuota
		ae.NonRetryable = true
		if strings.Contains(lowerMsg, "subscription_sharing_usage_limit_exceeded") {
			ae.Code = "subscription_sharing_usage_limit_exceeded"
		} else if ae.Code == "" {
			ae.Code = PauseReasonSubscriptionQuota
		}
		if detailsKind == "subscription-no-usage" {
			// Workspace Amp subscription plan exhausted applies across all models on this channel.
			ae.ProviderFamily = ""
		}
		return ae
	}

	// 2. Amp paid credits / balance exhausted.
	isCredits := lowerCode == "insufficient_credits" ||
		lowerCode == "insufficient-credits" ||
		lowerCode == "minimum-balance-required" ||
		strings.Contains(lowerMsg, "insufficient credits") ||
		strings.Contains(lowerMsg, "out of credits") ||
		strings.Contains(lowerMsg, "add amp credits")
	if isCredits {
		ae.StatusCode = http.StatusPaymentRequired
		ae.ErrorType = "insufficient_quota"
		ae.PauseReason = PauseReasonInsufficientCredits
		ae.ProviderFamily = ""
		ae.NonRetryable = true
		if ae.Code == "" {
			ae.Code = PauseReasonInsufficientCredits
		}
		return ae
	}

	// 3. Explicit provider or Amp auth/access failure.
	isAuth := lowerCode == "access_denied" ||
		lowerCode == "authorization_expired" ||
		strings.Contains(lowerMsg, "invalid_api_key") ||
		strings.Contains(lowerMsg, "invalid api key") ||
		strings.Contains(lowerMsg, "authentication failed") ||
		strings.Contains(lowerMsg, "unauthorized") ||
		strings.Contains(lowerMsg, "token expired") ||
		strings.Contains(lowerMsg, "token revoked")
	if isAuth {
		if lowerCode == "access_denied" {
			ae.StatusCode = http.StatusForbidden
		} else {
			ae.StatusCode = http.StatusUnauthorized
		}
		ae.ErrorType = "authentication_error"
		ae.PauseReason = PauseReasonProviderAuth
		ae.NonRetryable = true
		return ae
	}

	// 4. Rate limit without explicit subscription wording.
	if strings.Contains(lowerCode, "rate_limit") ||
		strings.Contains(lowerMsg, "rate_limit_exceeded") ||
		strings.Contains(lowerMsg, "rate limit") ||
		strings.Contains(lowerMsg, "too many requests") ||
		strings.Contains(lowerMsg, "status 429") ||
		strings.Contains(lowerMsg, "http 429") {
		ae.StatusCode = http.StatusTooManyRequests
		ae.ErrorType = "rate_limit_error"
		ae.NonRetryable = true
		if lowerCode == "model_provider_error" && ae.ProviderFamily != "" {
			ae.PauseReason = PauseReasonSubscriptionQuota
		}
		return ae
	}

	// 5. Client / request validation errors (e.g. context length exceeded).
	if strings.Contains(lowerMsg, "context_length_exceeded") ||
		strings.Contains(lowerMsg, "context window") ||
		strings.Contains(lowerMsg, "maximum context length") ||
		strings.Contains(lowerMsg, "invalid_request") {
		ae.StatusCode = http.StatusBadRequest
		ae.ErrorType = "invalid_request_error"
		ae.NonRetryable = true
		return ae
	}

	// 6. Any remaining fatal MODEL_PROVIDER_ERROR: Amp's threadActor already exhausted its own
	// internal retries before emitting a terminal error_set, so mark NonRetryable to prevent
	// AxonHub from spawning duplicate dead Error threads on the same channel.
	if strings.EqualFold(code, "MODEL_PROVIDER_ERROR") {
		ae.NonRetryable = true
		return ae
	}

	return ae
}

func classifySimpleError(se *SimpleErrorEvent) *ActorError {
	es := &ErrorSetEvent{}
	es.Error.Code = se.Code
	es.Error.Message = se.Message
	return classifyErrorSet(es, time.Now())
}
