// 职责: 边收边解 custom tool（apply_patch / exec 等自由格式工具）的输入：Devin 发的是 {"input":"..."}，把 input 的原文一段段解出来。
// 关联文件:
//   llm/transformer/devin/stream.go
//   llm/transformer/devin/stream_custom_tool_test.go
// 注意事项:
//   开头不是 {"input":" 时进入 fallback，不再边收边解，收尾时由 unwrapCustomInput 一次交出。
//   转义序列或汉字只收到一半时留到下一段再解；已经发出的内容不能收回，对不上时必须报错，不能把错的补丁当成功交出去。

package devin

import (
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

type customInputState uint8

const (
	customInputPrefix customInputState = iota
	customInputInString
	customInputDone
	customInputFallback
)

// customInputStream incrementally decodes the "input" string of a wrapped custom tool call.
type customInputStream struct {
	state customInputState
	pos   int
	sent  strings.Builder
}

// feed takes all raw arguments received so far and returns the newly decodable input text.
func (s *customInputStream) feed(raw string) string {
	if s.state == customInputPrefix {
		start, complete, ok := customInputPrefixEnd(raw)
		if !ok {
			s.state = customInputFallback
			return ""
		}
		if !complete {
			return ""
		}
		s.pos = start
		s.state = customInputInString
	}
	if s.state != customInputInString {
		return ""
	}

	var out strings.Builder
	i := s.pos
loop:
	for i < len(raw) {
		switch raw[i] {
		case '"':
			i++
			s.state = customInputDone
			break loop
		case '\\':
			text, size, ok := decodeJSONEscape(raw[i:])
			if !ok {
				s.state = customInputFallback
				break loop
			}
			if size == 0 {
				break loop // the escape is not complete yet
			}
			out.WriteString(text)
			i += size
		default:
			if !utf8.FullRuneInString(raw[i:]) {
				break loop
			}
			r, size := utf8.DecodeRuneInString(raw[i:])
			out.WriteRune(r)
			i += size
		}
	}
	s.pos = i
	fresh := out.String()
	s.sent.WriteString(fresh)
	return fresh
}

// finish returns the input that was not forwarded yet. ok is false when the final input
// contradicts what was already sent, so the call must not be reported as successful.
func (s *customInputStream) finish(raw string, truncated bool) (rest string, ok bool) {
	sent := s.sent.String()
	trimmed := strings.TrimSpace(raw)
	if !json.Valid([]byte(trimmed)) {
		if s.state == customInputDone {
			// The input string itself finished cleanly; allow a missing closing brace
			// (or truncation inside a trailing field), but reject unexpected trailing garbage.
			tail := strings.TrimSpace(raw[s.pos:])
			if tail == "" || (truncated && strings.HasPrefix(tail, ",")) {
				return "", true
			}
			return "", false
		}
		if truncated && s.state != customInputFallback {
			// Cut off mid-call before any invalid escape: keep what was decoded.
			return "", true
		}
		// Reject a recognized wrapper or partial wrapper prefix (e.g. `{"input":`) that is invalid JSON.
		if sent != "" || s.pos > 0 || (s.state == customInputPrefix && trimmed != "") {
			return "", false
		}
	}
	final := unwrapCustomInput(raw)
	if rest, found := strings.CutPrefix(final, sent); found {
		return rest, true
	}
	return "", false
}

// customInputPrefixEnd matches `{"input":"` (JSON whitespace allowed between tokens).
// start is where the string content begins; complete is false while more bytes are needed.
func customInputPrefixEnd(raw string) (start int, complete, ok bool) {
	i := 0
	for _, token := range []string{"{", `"input"`, ":", `"`} {
		for i < len(raw) && strings.IndexByte(" \t\r\n", raw[i]) >= 0 {
			i++
		}
		if rest := raw[i:]; len(rest) < len(token) {
			return 0, false, strings.HasPrefix(token, rest)
		}
		if !strings.HasPrefix(raw[i:], token) {
			return 0, false, false
		}
		i += len(token)
	}
	return i, true, true
}

// decodeJSONEscape decodes the escape sequence at the start of s. size is 0 when s ends
// before the sequence is complete; ok is false when the sequence is invalid.
func decodeJSONEscape(s string) (text string, size int, ok bool) {
	if len(s) < 2 {
		return "", 0, true
	}
	switch s[1] {
	case 'n':
		return "\n", 2, true
	case 't':
		return "\t", 2, true
	case 'r':
		return "\r", 2, true
	case 'b':
		return "\b", 2, true
	case 'f':
		return "\f", 2, true
	case '/', '\\', '"':
		return s[1:2], 2, true
	case 'u':
	default:
		return "", 0, false
	}

	r, complete, ok := decodeHex4(s[2:])
	if !ok || !complete {
		return "", 0, ok
	}
	if !utf16.IsSurrogate(r) {
		return string(r), 6, true
	}
	// A high surrogate needs the following \uXXXX. Unpaired surrogates become U+FFFD,
	// the same as encoding/json, so the streamed text matches unwrapCustomInput.
	if r < 0xDC00 {
		next := s[6:]
		if len(next) < 2 && strings.HasPrefix(`\u`, next) {
			return "", 0, true
		}
		if strings.HasPrefix(next, `\u`) {
			low, complete, ok := decodeHex4(next[2:])
			if !ok || !complete {
				return "", 0, ok
			}
			if pair := utf16.DecodeRune(r, low); pair != utf8.RuneError {
				return string(pair), 12, true
			}
		}
	}
	return string(utf8.RuneError), 6, true
}

func decodeHex4(s string) (r rune, complete, ok bool) {
	digits := s[:min(len(s), 4)]
	for i := range len(digits) {
		if strings.IndexByte("0123456789abcdefABCDEF", digits[i]) < 0 {
			return 0, false, false
		}
	}
	if len(digits) < 4 {
		return 0, false, true
	}
	v, err := strconv.ParseUint(digits, 16, 16)
	if err != nil {
		return 0, false, false
	}
	return rune(uint16(v)), true, true
}
