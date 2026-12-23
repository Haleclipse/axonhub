// 职责: 流式请求迟迟等不到首个内容时，先发 SSE 响应头和心跳，避免 Cloudflare 等前置代理按超时返回 524。
// 关联文件:
//   internal/server/api/chat.go
//   internal/server/api/sse_encoder.go
//   llm/pipeline/stream.go
// 注意事项:
//   响应头一旦发出就是 200，之后的错误只能作为 SSE 错误事件返回，也不能再带上游响应头；所以要等够 earlyKeepAliveDelay 才提前发。
//   编排在另一个 goroutine 里运行，panic 必须带回请求 goroutine，否则 gin 的恢复中间件接不住，整个进程会退出。
//   只有请求 goroutine 能写响应。

package api

import (
	"time"

	"github.com/gin-gonic/gin"

	"github.com/looplj/axonhub/internal/log"
	"github.com/looplj/axonhub/internal/server/orchestrator"
	"github.com/looplj/axonhub/llm/httpclient"
)

// earlyKeepAliveDelay stays below the 60s default of nginx and the 100s limit of Cloudflare,
// and is long enough for ordinary failures to keep their real HTTP status.
const earlyKeepAliveDelay = 45 * time.Second

type processOutcome struct {
	result   orchestrator.ChatCompletionResult
	err      error
	panicked any
}

func (handlers *ChatCompletionHandlers) earlyKeepAliveEnabled(request *httpclient.Request) bool {
	return handlers.sseKeepAlive.Enabled && handlers.sseKeepAlive.Interval > 0 &&
		handlers.sseHeartbeatFormat != sseHeartbeatNone && handlers.StreamWriter == nil && requestStreams(request)
}

// processKeepingAlive runs process and, once delay has passed without a result, starts the SSE
// response and sends heartbeats until process returns. committed reports that headers were sent.
func (handlers *ChatCompletionHandlers) processKeepingAlive(
	c *gin.Context,
	delay time.Duration,
	process func() (orchestrator.ChatCompletionResult, error),
) (result orchestrator.ChatCompletionResult, committed bool, err error) {
	ctx := c.Request.Context()
	done := make(chan processOutcome, 1)
	go func() {
		var outcome processOutcome
		defer func() {
			outcome.panicked = recover()
			done <- outcome
		}()
		outcome.result, outcome.err = process()
	}()

	timer := time.NewTimer(delay)
	defer timer.Stop()
	timerC := timer.C
	ctxDone := ctx.Done()
	for {
		select {
		case outcome := <-done:
			if outcome.panicked != nil {
				panic(outcome.panicked)
			}
			return outcome.result, committed, outcome.err

		case <-ctxDone:
			// The client left or the deadline passed: process sees the same context and returns.
			ctxDone, timerC = nil, nil

		case <-timerC:
			if !committed {
				committed = true
				c.Header("Access-Control-Allow-Origin", "*")
				setSSEHeaders(c)
				log.Info(ctx, "No upstream output yet, starting SSE response early", log.Duration("waited", delay))
			}
			if err := writeSSEHeartbeatEvent(ctx, c.Writer, handlers.sseHeartbeatFormat); err != nil {
				log.Warn(ctx, "Failed to write early SSE heartbeat", log.Cause(err))
				timerC = nil
				continue
			}
			timer.Reset(handlers.sseKeepAlive.Interval)
		}
	}
}

// failedStream reports err through the regular SSE writer, so an error after early headers uses
// the same protocol encoding and error policy as an error in the middle of a stream.
type failedStream struct{ err error }

func (*failedStream) Next() bool                       { return false }
func (*failedStream) Current() *httpclient.StreamEvent { return nil }
func (s *failedStream) Err() error                     { return s.err }
func (*failedStream) Close() error                     { return nil }
