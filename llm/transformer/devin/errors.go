// 职责: 将 Devin Connect/HTTP 错误映射为统一分类、暂停策略与脱敏后的客户可见报错文本。
// 关联文件:
//   llm/transformer/devin/stream.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   回落（api_provider != 87）必须报 503 Unavailable，以便上层编排器切换其他渠道重试。
//   聊天接口单次 401/unauthenticated 不直接判定令牌失效，需先由 GetUserStatus 复核。
//   对外错误文字会剔除 devin/windsurf/codeium/cognition 字样，替换为 upstream。

package devin

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/looplj/axonhub/llm"
)

const (
	// TokenSuspectPause is applied when chat returns 401 and verification is inconclusive.
	TokenSuspectPause = 30 * time.Minute
	// TokenValidPause is applied when chat returned 401 but GetUserStatus succeeded.
	TokenValidPause = 5 * time.Minute
	// AccountAccessPause is applied on account-level 403/402 errors.
	AccountAccessPause = 30 * time.Minute
	// QuotaFallbackPause is applied when daily/weekly reset timestamps are unknown.
	QuotaFallbackPause = 60 * time.Minute
	// MonthlyQuotaPause is applied on monthly quota exhaustion.
	MonthlyQuotaPause = 6 * time.Hour
	// DefaultRetryAfter is the default cooldown for rate limits without Retry-After.
	DefaultRetryAfter = time.Minute
	// HighDemandRetryAfter is the short cooldown for "high demand" capacity errors.
	HighDemandRetryAfter = 30 * time.Second
	// MaxRetryAfter caps upstream retry-after hints at 24h.
	MaxRetryAfter = 24 * time.Hour
	// LargeRequestBytes is the heuristic threshold for Devin's internal error on oversized payloads.
	LargeRequestBytes = 16 * 1024 * 1024
	// DefaultFallbackCooldown is the default pause after a ChatGPT-plan fallback.
	DefaultFallbackCooldown = 20 * time.Minute

	// FallbackErrorCode is emitted when strict mode aborts a non-87 response.
	FallbackErrorCode = "devin_plan_fallback"

	// UnsupportedAttachmentMessage matches cpr-devin's failover message for current-turn remote files.
	UnsupportedAttachmentMessage = "消息里有当前渠道处理不了的附件（远程图片链接、文件或音频）；图片请用 data URL 内嵌发送"
)

// ErrUnsupportedAttachment indicates the current user turn carries remote URL/file/audio input.
var ErrUnsupportedAttachment = errors.New(UnsupportedAttachmentMessage)

// PauseReason describes why a Devin channel/key should be temporarily paused.
type PauseReason string

const (
	PauseReasonFallback      PauseReason = "fallback"
	PauseReasonManual        PauseReason = "manual"
	PauseReasonDevinQuota    PauseReason = "devin_quota"
	PauseReasonAccountAccess PauseReason = "account_access"
	PauseReasonToken         PauseReason = "token"
)

// PauseSpec specifies how long a Devin account/key should be paused.
type PauseSpec struct {
	Duration      time.Duration
	UntilReset    bool
	WeeklyReset   bool
	ResetFallback time.Duration
}

// FailureKind mirrors cpr-devin's upstream failure taxonomy.
type FailureKind string

const (
	FailureInvalidRequest FailureKind = "invalid_request"
	FailureRateLimited    FailureKind = "rate_limited"
	FailureUnavailable    FailureKind = "unavailable"
	FailureTimeout        FailureKind = "timeout"
	FailureUnauthorized   FailureKind = "unauthorized"
	FailureProtocol       FailureKind = "protocol"
)

// ClassifiedError is the structured result of classifying a Devin Connect or HTTP error.
type ClassifiedError struct {
	Kind         FailureKind
	StatusCode   int
	Code         string
	Message      string
	RetryAfter   time.Duration
	PauseReason  PauseReason
	Pause        *PauseSpec
	TokenSuspect bool
}

// ToResponseError converts a classified error into an AxonHub *llm.ResponseError.
func (c ClassifiedError) ToResponseError() *llm.ResponseError {
	status := c.StatusCode
	if status < 400 || status > 599 {
		status = http.StatusBadGateway
	}
	return &llm.ResponseError{
		StatusCode: status,
		Detail: llm.ErrorDetail{
			Message: ClientMessage(c.Message),
			Type:    string(c.Kind),
			Code:    c.Code,
		},
	}
}

// FallbackError is returned when strict fallback protection aborts a reply whose
// api_provider is not ChatGPT plan (87).
type FallbackError struct {
	APIProvider uint64
	Cooldown    time.Duration
	Message     string
}

func (e *FallbackError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("upstream plan unavailable (api_provider=%d)", e.APIProvider)
}

// ToResponseError converts FallbackError into a 503 ResponseError for failover.
func (e *FallbackError) ToResponseError() *llm.ResponseError {
	return &llm.ResponseError{
		StatusCode: http.StatusServiceUnavailable,
		Detail: llm.ErrorDetail{
			Message: ClientMessage(e.Error()),
			Type:    string(FailureUnavailable),
			Code:    FallbackErrorCode,
		},
	}
}

// upstreamNames are stripped from client-facing error messages (ASCII, case-insensitive).
var upstreamNames = []string{"devin", "windsurf", "codeium", "cognition"}

// ClientMessage replaces upstream vendor names with "upstream" while preserving byte order.
func ClientMessage(message string) string {
	if message == "" {
		return ""
	}
	lower := asciiLower(message)
	var out strings.Builder
	out.Grow(len(message))

	for i := 0; i < len(message); {
		matched := false
		for _, name := range upstreamNames {
			if strings.HasPrefix(lower[i:], name) {
				out.WriteString("upstream")
				i += len(name)
				matched = true
				break
			}
		}
		if matched {
			continue
		}
		out.WriteByte(message[i])
		i++
	}
	return out.String()
}

// asciiLower lowercases only ASCII A-Z so byte indices remain identical to s.
func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

func anyContains(s string, words ...string) bool {
	for _, w := range words {
		if strings.Contains(s, w) {
			return true
		}
	}
	return false
}

func capRetryAfter(d time.Duration) time.Duration {
	if d > MaxRetryAfter {
		return MaxRetryAfter
	}
	return d
}

// ParseRetryAfter parses an integer-seconds Retry-After header.
func ParseRetryAfter(headers http.Header) time.Duration {
	raw := strings.TrimSpace(headers.Get("Retry-After"))
	if raw == "" {
		return 0
	}
	secs, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || secs <= 0 {
		return 0
	}
	return capRetryAfter(time.Duration(secs) * time.Second)
}

// Classify maps a Connect error code and message into a ClassifiedError.
// Mirrors cpr-devin 0.8.32/src/errors.rs.
func Classify(code, message string, requestBytes int, retryAfter time.Duration) ClassifiedError {
	lower := asciiLower(message)
	text := "Upstream: " + message
	quotaWords := anyContains(lower, "quota", "credit", "acu", "exhausted", "limit")

	switch code {
	case "unauthenticated":
		return ClassifiedError{
			Kind:         FailureRateLimited,
			StatusCode:   http.StatusUnauthorized,
			Code:         code,
			Message:      text,
			PauseReason:  PauseReasonToken,
			Pause:        &PauseSpec{Duration: TokenSuspectPause},
			TokenSuspect: true,
		}
	case "permission_denied":
		if strings.Contains(lower, "high demand") {
			return ClassifiedError{
				Kind:       FailureRateLimited,
				StatusCode: http.StatusTooManyRequests,
				Code:       code,
				Message:    text,
				RetryAfter: HighDemandRetryAfter,
			}
		}
		if anyContains(lower, "mcp configuration issue", "content policy") {
			return ClassifiedError{
				Kind:       FailureUnavailable,
				StatusCode: http.StatusBadGateway,
				Code:       code,
				Message:    text,
			}
		}
		return ClassifiedError{
			Kind:        FailureRateLimited,
			StatusCode:  http.StatusForbidden,
			Code:        code,
			Message:     text,
			PauseReason: PauseReasonAccountAccess,
			Pause:       &PauseSpec{Duration: AccountAccessPause},
		}
	case "resource_exhausted":
		if strings.Contains(lower, "internal error") && !quotaWords {
			errCode := code
			if requestBytes >= LargeRequestBytes {
				errCode = "request_too_large"
			}
			return ClassifiedError{
				Kind:       FailureUnavailable,
				StatusCode: http.StatusBadGateway,
				Code:       errCode,
				Message:    text,
			}
		}
		ra := retryAfter
		if ra <= 0 {
			ra = DefaultRetryAfter
		}
		return ClassifiedError{
			Kind:       FailureRateLimited,
			StatusCode: http.StatusTooManyRequests,
			Code:       code,
			Message:    text,
			RetryAfter: capRetryAfter(ra),
		}
	case "failed_precondition":
		if strings.Contains(lower, "quota") && strings.Contains(lower, "exhausted") && anyContains(lower, "daily", "weekly") {
			return ClassifiedError{
				Kind:        FailureRateLimited,
				StatusCode:  http.StatusTooManyRequests,
				Code:        code,
				Message:     text,
				PauseReason: PauseReasonDevinQuota,
				Pause: &PauseSpec{
					UntilReset:    true,
					WeeklyReset:   strings.Contains(lower, "weekly"),
					ResetFallback: QuotaFallbackPause,
				},
			}
		}
		if strings.Contains(lower, "monthly") && quotaWords {
			return ClassifiedError{
				Kind:        FailureRateLimited,
				StatusCode:  http.StatusTooManyRequests,
				Code:        code,
				Message:     text,
				PauseReason: PauseReasonDevinQuota,
				Pause:       &PauseSpec{Duration: MonthlyQuotaPause},
			}
		}
		if quotaWords {
			ra := retryAfter
			if ra <= 0 {
				ra = DefaultRetryAfter
			}
			return ClassifiedError{
				Kind:       FailureRateLimited,
				StatusCode: http.StatusTooManyRequests,
				Code:       code,
				Message:    text,
				RetryAfter: capRetryAfter(ra),
			}
		}
		return ClassifiedError{
			Kind:       FailureInvalidRequest,
			StatusCode: http.StatusBadRequest,
			Code:       code,
			Message:    text,
		}
	case "invalid_argument":
		if strings.Contains(lower, "internal error") {
			return ClassifiedError{
				Kind:       FailureUnavailable,
				StatusCode: http.StatusBadGateway,
				Code:       code,
				Message:    text,
			}
		}
		if anyContains(lower, "too long", "context length", "too many tokens", "context window") {
			return ClassifiedError{
				Kind:       FailureInvalidRequest,
				StatusCode: http.StatusBadRequest,
				Code:       "context_length_exceeded",
				Message:    text,
			}
		}
		return ClassifiedError{
			Kind:       FailureInvalidRequest,
			StatusCode: http.StatusBadRequest,
			Code:       code,
			Message:    text,
		}
	case "deadline_exceeded":
		return ClassifiedError{
			Kind:       FailureTimeout,
			StatusCode: http.StatusGatewayTimeout,
			Code:       code,
			Message:    text,
		}
	case "canceled":
		return ClassifiedError{
			Kind:       FailureUnavailable,
			StatusCode: 499,
			Code:       code,
			Message:    text,
		}
	case "unavailable":
		return ClassifiedError{
			Kind:       FailureUnavailable,
			StatusCode: http.StatusServiceUnavailable,
			Code:       code,
			Message:    text,
		}
	default:
		return ClassifiedError{
			Kind:       FailureUnavailable,
			StatusCode: http.StatusBadGateway,
			Code:       code,
			Message:    text,
		}
	}
}

// ClassifyHTTP maps a non-200 HTTP response (possibly carrying Connect JSON) into a ClassifiedError.
func ClassifyHTTP(status int, body []byte, requestBytes int, retryAfter time.Duration) ClassifiedError {
	if code, msg, ok := parseConnectJSONError(body); ok {
		return Classify(code, msg, requestBytes, retryAfter)
	}

	text := fmt.Sprintf("Upstream HTTP %d", status)
	sample := body
	if len(sample) > 4096 {
		sample = sample[:4096]
	}
	lower := asciiLower(string(sample))

	switch status {
	case http.StatusUnauthorized:
		return ClassifiedError{
			Kind:         FailureRateLimited,
			StatusCode:   http.StatusUnauthorized,
			Code:         "unauthenticated",
			Message:      text,
			PauseReason:  PauseReasonToken,
			Pause:        &PauseSpec{Duration: TokenSuspectPause},
			TokenSuspect: true,
		}
	case http.StatusPaymentRequired:
		return ClassifiedError{
			Kind:        FailureRateLimited,
			StatusCode:  http.StatusPaymentRequired,
			Code:        "payment_required",
			Message:     text,
			PauseReason: PauseReasonAccountAccess,
			Pause:       &PauseSpec{Duration: AccountAccessPause},
		}
	case http.StatusForbidden:
		if anyContains(lower, "challenge-platform", "cf-mitigated", "cf-chl", "just a moment") {
			return ClassifiedError{
				Kind:       FailureRateLimited,
				StatusCode: http.StatusForbidden,
				Code:       "cloudflare_challenge",
				Message:    text,
				RetryAfter: DefaultRetryAfter,
			}
		}
		return ClassifiedError{
			Kind:        FailureRateLimited,
			StatusCode:  http.StatusForbidden,
			Code:        "permission_denied",
			Message:     text,
			PauseReason: PauseReasonAccountAccess,
			Pause:       &PauseSpec{Duration: AccountAccessPause},
		}
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		return ClassifiedError{
			Kind:       FailureTimeout,
			StatusCode: status,
			Code:       "timeout",
			Message:    text,
		}
	case http.StatusRequestEntityTooLarge:
		return ClassifiedError{
			Kind:       FailureInvalidRequest,
			StatusCode: http.StatusRequestEntityTooLarge,
			Code:       "request_too_large",
			Message:    text,
		}
	case http.StatusTooManyRequests:
		ra := retryAfter
		if ra <= 0 {
			ra = DefaultRetryAfter
		}
		return ClassifiedError{
			Kind:       FailureRateLimited,
			StatusCode: http.StatusTooManyRequests,
			Code:       "rate_limited",
			Message:    text,
			RetryAfter: capRetryAfter(ra),
		}
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return ClassifiedError{
			Kind:       FailureInvalidRequest,
			StatusCode: status,
			Code:       "invalid_request",
			Message:    text,
		}
	default:
		return ClassifiedError{
			Kind:       FailureUnavailable,
			StatusCode: status,
			Code:       "upstream_error",
			Message:    text,
		}
	}
}

func parseConnectJSONError(body []byte) (string, string, bool) {
	if len(body) == 0 {
		return "", "", false
	}
	var payload struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.Code == "" {
		return "", "", false
	}
	return payload.Code, payload.Message, true
}
