// 职责: 验证首个内容到达前的 SSE 心跳：快速失败保留状态码、超时后提前发头、迟到的错误、客户端断开与 panic 传递。
// 关联文件:
//   internal/server/api/early_keepalive.go
//   internal/server/api/chat.go

package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/server/orchestrator"
	"github.com/looplj/axonhub/llm/httpclient"
)

func earlyKeepAliveContext(ctx context.Context) (*ChatCompletionHandlers, *gin.Context, *httptest.ResponseRecorder) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(ctx)
	h := &ChatCompletionHandlers{
		streamAdapterFactory: newResponsesStreamAdapter,
		sseKeepAlive:         SSEKeepAliveConfig{Enabled: true, Interval: time.Millisecond},
		sseHeartbeatFormat:   sseHeartbeatOpenAI,
	}
	return h, c, w
}

func TestProcessKeepingAlive_FastResultLeavesResponseUntouched(t *testing.T) {
	h, c, w := earlyKeepAliveContext(t.Context())
	want := errors.New("boom")
	_, committed, err := h.processKeepingAlive(c, time.Hour, func() (orchestrator.ChatCompletionResult, error) {
		return orchestrator.ChatCompletionResult{}, want
	})
	require.ErrorIs(t, err, want)
	require.False(t, committed)
	require.False(t, c.Writer.Written(), "a fast failure keeps its real HTTP status")
	require.Empty(t, w.Body.String())
}

func TestProcessKeepingAlive_SlowResultSendsHeadersAndHeartbeats(t *testing.T) {
	h, c, w := earlyKeepAliveContext(t.Context())
	release := make(chan struct{})
	time.AfterFunc(60*time.Millisecond, func() { close(release) })
	_, committed, err := h.processKeepingAlive(c, time.Millisecond, func() (orchestrator.ChatCompletionResult, error) {
		<-release
		return orchestrator.ChatCompletionResult{}, errors.New("upstream broke")
	})
	require.True(t, committed)
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Header().Get("Content-Type"), "text/event-stream")
	require.GreaterOrEqual(t, strings.Count(w.Body.String(), ": keep-alive\n\n"), 2)

	// The late error reaches the client as a protocol error event.
	h.writeSSEStream(c, newUpstreamErrorStream(c.Request.Context(), &failedStream{err: err}, nil))
	require.Equal(t, 1, strings.Count(w.Body.String(), "event:error\n"))
}

func TestProcessKeepingAlive_StopsWritingAfterClientLeaves(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	h, c, w := earlyKeepAliveContext(ctx)
	cancel()
	_, committed, err := h.processKeepingAlive(c, 20*time.Millisecond, func() (orchestrator.ChatCompletionResult, error) {
		<-ctx.Done()
		time.Sleep(60 * time.Millisecond)
		return orchestrator.ChatCompletionResult{}, ctx.Err()
	})
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, committed)
	require.Empty(t, w.Body.String())
}

func TestProcessKeepingAlive_PanicReturnsToRequestGoroutine(t *testing.T) {
	h, c, _ := earlyKeepAliveContext(t.Context())
	require.PanicsWithValue(t, "bug", func() {
		_, _, _ = h.processKeepingAlive(c, time.Hour, func() (orchestrator.ChatCompletionResult, error) { panic("bug") })
	})
}

func TestEarlyKeepAliveEnabled(t *testing.T) {
	h, _, _ := earlyKeepAliveContext(t.Context())
	streaming := &httpclient.Request{Path: "/v1/responses", Body: []byte(`{"stream":true}`)}
	require.True(t, h.earlyKeepAliveEnabled(streaming))
	require.False(t, h.earlyKeepAliveEnabled(&httpclient.Request{Path: "/v1/responses", Body: []byte(`{}`)}))
	h.sseKeepAlive.Enabled = false
	require.False(t, h.earlyKeepAliveEnabled(streaming), "off by default")
}
