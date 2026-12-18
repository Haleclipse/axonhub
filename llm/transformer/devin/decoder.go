// 职责: 将 Connect-RPC 二进制响应流逐帧解码为 JSON StreamEvent，供流状态机、模型名提取和日志落库使用。
// 关联文件:
//   llm/transformer/devin/connect.go
//   llm/transformer/devin/wire.go
//   llm/transformer/devin/outbound.go
//   llm/modelname/model.go
// 注意事项:
//   刻意不注册全局 Content-Type，仅通过请求级 httpclient.Request.StreamDecoder 挂载。
//   每个 protobuf 帧在解码器中转换为 JSON，确保落入 Postgres jsonb 与 modelname.FromEvent 均安全可读。
//   取消时调用 httpclient.StreamContextError，保留上游流空闲超时原因。

package devin

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/looplj/axonhub/llm/httpclient"
)

const (
	eventTypeFrame     = "frame"
	eventTypeEndStream = "end_stream"
	eventTypeError     = "error"
)

type streamErrorEvent struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Protocol  bool   `json:"protocol,omitempty"`
	Malformed bool   `json:"malformed,omitempty"`
}

func newConnectDecoder(ctx context.Context, rc io.ReadCloser) httpclient.StreamDecoder {
	return &connectDecoder{
		ctx:  ctx,
		body: rc,
	}
}

type connectDecoder struct {
	ctx     context.Context
	body    io.ReadCloser
	current *httpclient.StreamEvent
	err     error
	closed  bool
}

var _ httpclient.StreamDecoder = (*connectDecoder)(nil)

func (d *connectDecoder) Next() bool {
	if d.err != nil || d.closed {
		return false
	}

	select {
	case <-d.ctx.Done():
		d.err = httpclient.StreamContextError(d.ctx)
		_ = d.Close()
		return false
	default:
	}

	frame, err := readConnectFrame(d.body)
	if err != nil {
		if ctxErr := httpclient.StreamContextError(d.ctx); ctxErr != nil {
			d.err = ctxErr
		} else if !errors.Is(err, io.EOF) {
			d.err = err
		}
		_ = d.Close()
		return false
	}

	payload := frame.Payload
	if frame.Flags&connectFlagCompressed != 0 {
		// We do not request compression on the wire, mirroring cpr-devin's strict check.
		ev, _ := json.Marshal(streamErrorEvent{
			Code:     "protocol",
			Message:  "upstream returned a compressed frame that was not requested",
			Protocol: true,
		})
		d.current = &httpclient.StreamEvent{Type: eventTypeError, Data: ev}
		_ = d.Close()
		return true
	}

	if frame.Flags&connectFlagEndStream != 0 {
		endErr, parseErr := parseEndStream(payload)
		if parseErr != nil {
			ev, _ := json.Marshal(streamErrorEvent{
				Code:      "protocol",
				Message:   "upstream returned a malformed end-of-stream frame",
				Protocol:  true,
				Malformed: true,
			})
			d.current = &httpclient.StreamEvent{Type: eventTypeError, Data: ev}
			_ = d.Close()
			return true
		}
		if endErr != nil {
			ev, _ := json.Marshal(endErr)
			d.current = &httpclient.StreamEvent{Type: eventTypeEndStream, Data: ev}
			_ = d.Close()
			return true
		}
		d.current = &httpclient.StreamEvent{Type: eventTypeEndStream, Data: []byte("{}")}
		_ = d.Close()
		return true
	}

	parsed, parseErr := ParseChatFrame(payload)
	if parseErr != nil {
		ev, _ := json.Marshal(streamErrorEvent{
			Code:     "protocol",
			Message:  "upstream returned an invalid frame",
			Protocol: true,
		})
		d.current = &httpclient.StreamEvent{Type: eventTypeError, Data: ev}
		_ = d.Close()
		return true
	}

	data, marshalErr := json.Marshal(parsed)
	if marshalErr != nil {
		d.err = marshalErr
		_ = d.Close()
		return false
	}
	d.current = &httpclient.StreamEvent{Type: eventTypeFrame, Data: data}
	return true
}

func (d *connectDecoder) Current() *httpclient.StreamEvent {
	return d.current
}

func (d *connectDecoder) Err() error {
	return d.err
}

func (d *connectDecoder) Close() error {
	if d.closed {
		return nil
	}
	d.closed = true
	if d.body != nil {
		return d.body.Close()
	}
	return nil
}
