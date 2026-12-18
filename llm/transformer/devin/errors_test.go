// 职责: 验证 Devin 错误分类、上游厂商名脱敏、Retry-After 解析与积分估算公式（对齐 cpr-devin 单测）。
// 关联文件:
//   llm/transformer/devin/errors.go
//   llm/transformer/devin/credits.go

package devin

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestErrors_ParityWithRust(t *testing.T) {
	require.Equal(t, FailureRateLimited, Classify("permission_denied", "High demand, try later", 0, 0).Kind)
	require.Equal(t, FailureUnavailable, Classify("permission_denied", "Unable to process request due to an MCP configuration issue", 0, 0).Kind)
	require.Equal(t, FailureUnavailable, Classify("permission_denied", "blocked by our content policy", 0, 0).Kind)
	require.Equal(t, FailureUnavailable, Classify("resource_exhausted", "an internal error occurred", 0, 0).Kind)
	large := Classify("resource_exhausted", "an internal error occurred", LargeRequestBytes, 0)
	require.Equal(t, 502, large.StatusCode)
	require.Equal(t, "request_too_large", large.Code)
	require.Equal(t, FailureRateLimited, Classify("resource_exhausted", "rate limit", 0, 0).Kind)
	require.Equal(t, FailureUnavailable, Classify("invalid_argument", "an internal error occurred (trace ID: x)", 0, 0).Kind)
	require.Equal(t, FailureInvalidRequest, Classify("invalid_argument", "bad", 0, 0).Kind)
	require.Equal(t, "context_length_exceeded", Classify("invalid_argument", "input is too long", 0, 0).Code)
	require.Equal(t, FailureTimeout, Classify("deadline_exceeded", "slow", 0, 0).Kind)
	require.Equal(t, FailureUnavailable, Classify("internal", "boom", 0, 0).Kind)

	unauth := Classify("unauthenticated", "invalid api key", 0, 0)
	require.True(t, unauth.TokenSuspect)
	require.Equal(t, PauseReasonToken, unauth.PauseReason)
	require.Equal(t, TokenSuspectPause, unauth.Pause.Duration)

	httpUnauth := ClassifyHTTP(401, []byte(`{"code":"unauthenticated","message":"invalid api key"}`), 0, 0)
	require.True(t, httpUnauth.TokenSuspect)
	require.Equal(t, "Upstream: invalid api key", httpUnauth.Message)

	weekly := Classify("failed_precondition", "Your weekly usage quota has been exhausted.", 0, 0)
	require.Equal(t, PauseReasonDevinQuota, weekly.PauseReason)
	require.True(t, weekly.Pause.UntilReset)
	require.True(t, weekly.Pause.WeeklyReset)

	cf := ClassifyHTTP(403, []byte("<html>challenge-platform</html>"), 0, 0)
	require.Equal(t, FailureRateLimited, cf.Kind)
	require.Nil(t, cf.Pause)

	require.Equal(t, 12*time.Second, ParseRetryAfter(http.Header{"Retry-After": []string{"12"}}))
	require.Equal(t, time.Duration(0), ParseRetryAfter(http.Header{}))

	require.Equal(
		t,
		"upstream returned an empty reply; upstream/upstream 出错 upstream",
		ClientMessage("Devin returned an empty reply; WINDSURF/codeium 出错 Cognition"),
	)
}

func TestCredits_ParityWithRust(t *testing.T) {
	require.Equal(t, uint64(1_210_000), EstimateCreditsMilli("gpt-6.3-astra", 2_000_000, 1_000_000, 1_000_000))
	require.Equal(t, uint64(1_525_000), EstimateCreditsMilli("gpt-6-astra", 2_000_000, 1_000_000, 1_000_000))
	require.Equal(t, uint64(50_000), EstimateCreditsMilli("gpt-6.2-sol", 1_000_000, 0, 0))
	require.Equal(t, uint64(2_500), EstimateCreditsMilli("gpt-6.2-sol", 1_000_000, 1_000_000, 0))
	require.Equal(t, uint64(5_000), EstimateCreditsMilli("gpt-6-sol", 1_000_000, 1_000_000, 0))
	require.Equal(t, uint64(15_000), EstimateCreditsMilli("gpt-6-luna", 1_000_000, 0, 1_000_000))
	require.Equal(t, uint64(250_000), EstimateCreditsMilli("gpt-6.1-terra", 0, 0, 1_000_000))
	require.Equal(t, uint64(0), EstimateCreditsMilli("gpt-6.2-sol", 10, 20, 0))
}
