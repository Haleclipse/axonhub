// 职责: 实现 Connect-RPC 5 字节流式帧编解码、可选 gzip 解压与 end-stream 错误解析。
// 关联文件:
//   llm/transformer/devin/decoder.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   Devin 没有公开 .proto，Connect-RPC 框架依赖生成类型，因此这里复用标准库与 encoding/binary 处理帧封包。
//   结束帧不是合法 JSON 时必须报错，否则截断的回复会被当作正常 EOF。

package devin

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	// connectFlagCompressed marks a Connect envelope payload as compressed (gzip).
	connectFlagCompressed byte = 0x01
	// connectFlagEndStream marks the terminal JSON metadata/error envelope.
	connectFlagEndStream byte = 0x02

	// maxConnectFrameBytes matches cpr-devin and CLIProxyAPI's 16 MiB envelope cap.
	maxConnectFrameBytes = 16 * 1024 * 1024
)

// ErrFrameTooLarge is returned when a Connect envelope declares more than 16 MiB.
var ErrFrameTooLarge = errors.New("devin connect frame exceeds 16 MiB limit")

// ErrMalformedEndStream is returned when an end-of-stream envelope is not valid JSON.
var ErrMalformedEndStream = errors.New("devin returned a malformed end-of-stream frame")

type connectFrame struct {
	Flags   byte
	Payload []byte
}

// encodeConnectFrame wraps a raw protobuf message in an uncompressed Connect envelope.
func encodeConnectFrame(message []byte) []byte {
	frame := make([]byte, 5+len(message))
	frame[0] = 0
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(message)))
	copy(frame[5:], message)
	return frame
}

// readConnectFrame reads one complete Connect envelope from r.
// It returns io.EOF only on a clean boundary before the next 5-byte header.
func readConnectFrame(r io.Reader) (connectFrame, error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return connectFrame{}, err
	}

	flags := header[0]
	length := binary.BigEndian.Uint32(header[1:5])
	if int(length) > maxConnectFrameBytes {
		return connectFrame{}, fmt.Errorf("%w: %d bytes", ErrFrameTooLarge, length)
	}

	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			if errors.Is(err, io.EOF) {
				return connectFrame{}, io.ErrUnexpectedEOF
			}
			return connectFrame{}, err
		}
	}

	return connectFrame{Flags: flags, Payload: payload}, nil
}

// decompressGzip inflates a gzip-compressed Connect envelope with a strict cap.
func decompressGzip(payload []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	defer func() { _ = zr.Close() }()

	data, err := io.ReadAll(io.LimitReader(zr, maxConnectFrameBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxConnectFrameBytes {
		return nil, ErrFrameTooLarge
	}
	return data, nil
}

// endStreamError represents the JSON error object in a Connect end-stream frame.
type endStreamError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// parseEndStream parses the terminal Connect envelope JSON.
// Returns (nil, nil) when the stream ended cleanly without an error field.
func parseEndStream(payload []byte) (*endStreamError, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return nil, nil
	}

	var envelope struct {
		Error *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(trimmed, &envelope); err != nil {
		return nil, ErrMalformedEndStream
	}
	if envelope.Error == nil {
		return nil, nil
	}

	code := envelope.Error.Code
	if code == "" {
		code = "unknown"
	}
	return &endStreamError{
		Code:    code,
		Message: envelope.Error.Message,
	}, nil
}
