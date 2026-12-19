// 职责: 使用官方 protowire 编解码 Devin Connect-RPC 消息（ChatRequest、ChatFrame、GetUserStatus）及派生 ID/设备指纹。
// 关联文件:
//   llm/transformer/devin/connect.go
//   llm/transformer/devin/request.go
//   llm/transformer/devin/decoder.go
//   llm/transformer/devin/outbound.go
// 注意事项:
//   Devin 无公开 .proto，字段号对齐 cpr-devin 0.8.32/src/devin.rs（2026-12-17 官方 CLI 3000.17.16 抓包）。
//   uuidFromKey 按 SHA-256 前 16 字节置 v4 版本位，与 cpr-devin src/ids.rs 逐字节一致，保证缓存键与消息 ID 对齐。
//   system_prompt 为空或全空白时必须填 "."，否则上游会注入约 370 token 的默认提示。

package devin

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	// DefaultBaseURL is Devin's Connect-RPC API server origin.
	DefaultBaseURL = "https://server.codeium.com"
	// ChatPath is the streaming Connect-RPC endpoint for inference.
	ChatPath = "/exa.api_server_pb.ApiServerService/GetChatMessage"
	// UserStatusPath is the unary protobuf endpoint for account status & token verification.
	UserStatusPath = "/exa.seat_management_pb.SeatManagementService/GetUserStatus"

	// ProviderChatGPTPlan indicates the reply is billed to the linked ChatGPT plan.
	ProviderChatGPTPlan uint64 = 87
	// ProviderDevinCredits indicates the reply fell back to Devin credits.
	ProviderDevinCredits uint64 = 66

	emptySystemPromptPlaceholder = "."
	cacheControlEphemeral        = uint64(1)
	clientName                   = "devin-cli"
	clientLang                   = "en"
	clientChannel                = "chisel"
	clientOSLinux                = "linux"
)

// Identity carries the Devin CLI client metadata sent on every RPC.
type Identity struct {
	ClientVersion string
	Token         string
	OS            string
	Fingerprint   string
}

// DeviceFingerprint deterministically derives a 732-char lowercase hex fingerprint from seed,
// matching cpr-devin 0.8.32/src/devin.rs::device_fingerprint.
func DeviceFingerprint(seed string) string {
	var out strings.Builder
	out.Grow(768)
	for counter := 0; out.Len() < 732; counter++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s-%d", seed, counter)))
		out.WriteString(hex.EncodeToString(sum[:]))
	}
	return out.String()[:732]
}

// uuidFromKey derives a deterministic UUID-shaped string from key,
// matching cpr-devin 0.8.32/src/ids.rs::uuid_from_key.
func uuidFromKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	var b [16]byte
	copy(b[:], sum[:16])
	return formatUUID(b)
}

func uuidV4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return formatUUID(b), nil
}

func randomHex(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func formatUUID(b [16]byte) string {
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// ChatRequest is the JSON-serializable wire representation placed in httpclient.Request.Body
// so request logs and DB persistence stay valid JSON. devinExecutor encodes it to protobuf.
type ChatRequest struct {
	Model           string        `json:"model"`
	ModelUID        string        `json:"model_uid"`
	ReasoningEffort string        `json:"reasoning_effort,omitempty"`
	SystemPrompt    string        `json:"system_prompt"`
	ToolChoice      *ToolChoice   `json:"tool_choice,omitempty"`
	Prompts         []WirePrompt  `json:"prompts"`
	Tools           []ToolSpec    `json:"tools,omitempty"`
	MaxTokens       uint64        `json:"max_tokens"`
	CacheKey        string        `json:"cache_key"`
	SessionID       string        `json:"session_id,omitempty"`
	PolicyKey       string        `json:"policy_key,omitempty"`
	TurnIndex       uint64        `json:"turn_index"`
	JSONOutput      bool          `json:"json_output,omitempty"`
	JSONCheck       *JSONCheck    `json:"json_check,omitempty"`
	Compaction      bool          `json:"compaction,omitempty"`
	ToolRoutes      []ToolRouteKV `json:"tool_routes,omitempty"`
	// PlanBilled toggles api_provider==87 enforcement (true for gpt-* models).
	PlanBilled bool `json:"plan_billed"`
}

// ToolChoice represents Devin's field 12 tool_choice message.
type ToolChoice struct {
	Mode string `json:"mode,omitempty"`
	Tool string `json:"tool,omitempty"`
}

// ToolSpec represents one tool definition sent in field 10.
type ToolSpec struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Parameters  string `json:"parameters,omitempty"`
}

// ToolRouteKV maps a wire tool name back to its client name/namespace/custom flag.
type ToolRouteKV struct {
	WireName  string `json:"wire_name"`
	Name      string `json:"name"`
	Namespace string `json:"namespace,omitempty"`
	Custom    bool   `json:"custom,omitempty"`
}

// WirePrompt pairs a message ID with a Turn.
type WirePrompt struct {
	ID   string `json:"id"`
	Turn Turn   `json:"turn"`
}

// Turn represents one translated Devin message.
type Turn struct {
	// Source: 1 = user, 2 = assistant, 4 = tool result.
	Source          uint64         `json:"source"`
	CacheBreakpoint bool           `json:"cache_breakpoint,omitempty"`
	Text            string         `json:"text"`
	ToolCalls       []WireToolCall `json:"tool_calls,omitempty"`
	ToolCallID      string         `json:"tool_call_id,omitempty"`
	Images          []WireImage    `json:"images,omitempty"`
	Thinking        string         `json:"thinking,omitempty"`
	Signature       []byte         `json:"signature,omitempty"`
	SignatureType   string         `json:"signature_type,omitempty"`
	// ReasoningOrigin scopes replay to the issuing account/model; never sent on wire.
	ReasoningOrigin string `json:"-"`
}

// WireToolCall represents a historical tool call on an assistant turn.
type WireToolCall struct {
	ID        string `json:"id,omitempty"`
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

// WireImage represents an inline base64 image attachment.
type WireImage struct {
	Data string `json:"data"`
	MIME string `json:"mime"`
}

// MoveSystemIntoUser moves system_prompt to the beginning of the first user turn.
// Returns false when system_prompt is empty or no user turn exists.
func (r *ChatRequest) MoveSystemIntoUser() bool {
	if r.SystemPrompt == "" {
		return false
	}
	for i := range r.Prompts {
		if r.Prompts[i].Turn.Source != 1 {
			continue
		}
		sys := r.SystemPrompt
		r.SystemPrompt = ""
		if r.Prompts[i].Turn.Text == "" {
			r.Prompts[i].Turn.Text = sys
		} else {
			r.Prompts[i].Turn.Text = sys + "\n\n" + r.Prompts[i].Turn.Text
		}
		return true
	}
	return false
}

// UsageRecord represents one ModelUsageStats entry (frame field 7).
type UsageRecord struct {
	APIProvider      *uint64 `json:"api_provider,omitempty"`
	InputTokens      *uint64 `json:"input_tokens,omitempty"`
	OutputTokens     *uint64 `json:"output_tokens,omitempty"`
	CacheWriteTokens *uint64 `json:"cache_write_tokens,omitempty"`
	CacheReadTokens  *uint64 `json:"cache_read_tokens,omitempty"`
	ModelUID         string  `json:"model_uid,omitempty"`
	// PlanBilledFlag maps ModelUsageStats field 13 (varint=1 observed on final ChatGPT-plan frames).
	PlanBilledFlag *uint64 `json:"plan_billed_flag,omitempty"`
}

// ToolCallDelta represents one streamed tool call delta (frame field 6).
type ToolCallDelta struct {
	ID          string `json:"id,omitempty"`
	Name        string `json:"name,omitempty"`
	Arguments   string `json:"arguments,omitempty"`
	InvalidJSON string `json:"invalid_json,omitempty"`
}

// SourceRole returns the human-readable role name for a Devin protobuf Turn.Source value.
func SourceRole(source uint64) string {
	switch source {
	case 1:
		return "user"
	case 2:
		return "assistant"
	case 4:
		return "tool"
	default:
		return fmt.Sprintf("source_%d", source)
	}
}

// wireBytes marshals valid UTF-8 byte slices as readable JSON strings for execution logs
// and response chunks, while falling back to {"base64":"..."} for split UTF-8 fragments
// or raw binary payloads so byte-level round-tripping remains lossless.
type wireBytes []byte

func (w wireBytes) MarshalJSON() ([]byte, error) {
	if len(w) == 0 {
		return []byte("null"), nil
	}
	if utf8.Valid(w) {
		return json.Marshal(string(w))
	}
	return json.Marshal(struct {
		Base64 string `json:"base64"`
	}{
		Base64: base64.StdEncoding.EncodeToString(w),
	})
}

func (w *wireBytes) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*w = nil
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*w = wireBytes(s)
		return nil
	}
	if trimmed[0] == '{' {
		var wrapped struct {
			Base64 string `json:"base64"`
		}
		if err := json.Unmarshal(trimmed, &wrapped); err != nil {
			return err
		}
		decoded, err := base64.StdEncoding.DecodeString(wrapped.Base64)
		if err != nil {
			return err
		}
		*w = wireBytes(decoded)
		return nil
	}
	return fmt.Errorf("invalid wireBytes JSON: %s", string(trimmed))
}

// ChatFrame represents the decoded contents of one GetChatMessage stream frame.
type ChatFrame struct {
	Text          wireBytes       `json:"text,omitempty"`
	Thinking      wireBytes       `json:"thinking,omitempty"`
	Signature     wireBytes       `json:"signature,omitempty"`
	SignatureType string          `json:"signature_type,omitempty"`
	StopReason    *uint64         `json:"stop_reason,omitempty"`
	Usage         []UsageRecord   `json:"usage,omitempty"`
	ToolCalls     []ToolCallDelta `json:"tool_calls,omitempty"`
}

// UserStatus holds parsed fields from GetUserStatus.
type UserStatus struct {
	Plan                  string `json:"plan,omitempty"`
	Email                 string `json:"email,omitempty"`
	ChatGPTPlanStatus     string `json:"chatgpt_plan_status,omitempty"`
	DailyRemainingPercent *uint64 `json:"daily_remaining_percent,omitempty"`
	WeeklyRemainingPercent *uint64 `json:"weekly_remaining_percent,omitempty"`
	DailyResetAt          *uint64 `json:"daily_reset_at,omitempty"`
	WeeklyResetAt         *uint64 `json:"weekly_reset_at,omitempty"`
	PlanEnd               *uint64 `json:"plan_end,omitempty"`
}

func appendVarintField(dst []byte, num protowire.Number, v uint64) []byte {
	dst = protowire.AppendTag(dst, num, protowire.VarintType)
	return protowire.AppendVarint(dst, v)
}

func appendFixed64Field(dst []byte, num protowire.Number, v uint64) []byte {
	dst = protowire.AppendTag(dst, num, protowire.Fixed64Type)
	return protowire.AppendFixed64(dst, v)
}

func appendDoubleField(dst []byte, num protowire.Number, v float64) []byte {
	return appendFixed64Field(dst, num, math.Float64bits(v))
}

func appendBytesField(dst []byte, num protowire.Number, v []byte) []byte {
	dst = protowire.AppendTag(dst, num, protowire.BytesType)
	return protowire.AppendBytes(dst, v)
}

func appendStringField(dst []byte, num protowire.Number, v string) []byte {
	dst = protowire.AppendTag(dst, num, protowire.BytesType)
	return protowire.AppendString(dst, v)
}

func appendClientMetadata(dst []byte, id Identity) []byte {
	osName := id.OS
	if osName == "" {
		osName = clientOSLinux
	}
	var meta []byte
	meta = appendStringField(meta, 1, clientName)
	meta = appendStringField(meta, 2, id.ClientVersion)
	meta = appendStringField(meta, 3, id.Token)
	meta = appendStringField(meta, 4, clientLang)
	meta = appendStringField(meta, 5, osName)
	meta = appendStringField(meta, 7, id.ClientVersion)
	meta = appendStringField(meta, 12, clientChannel)
	meta = appendStringField(meta, 28, clientChannel)
	meta = appendStringField(meta, 31, id.Fingerprint)
	return appendBytesField(dst, 1, meta)
}

func appendPrompt(dst []byte, wp WirePrompt, breakpoint bool) []byte {
	var msg []byte
	msg = appendStringField(msg, 1, wp.ID)
	msg = appendVarintField(msg, 2, wp.Turn.Source)
	msg = appendStringField(msg, 3, wp.Turn.Text)
	if breakpoint {
		var opts []byte
		opts = appendVarintField(opts, 1, cacheControlEphemeral)
		msg = appendBytesField(msg, 8, opts)
	}
	for _, tc := range wp.Turn.ToolCalls {
		var call []byte
		if tc.ID != "" {
			call = appendStringField(call, 1, tc.ID)
		}
		if tc.Name != "" {
			call = appendStringField(call, 2, tc.Name)
		}
		if tc.Arguments != "" {
			call = appendStringField(call, 3, tc.Arguments)
		}
		msg = appendBytesField(msg, 6, call)
	}
	if wp.Turn.ToolCallID != "" {
		msg = appendStringField(msg, 7, wp.Turn.ToolCallID)
	}
	for _, img := range wp.Turn.Images {
		var im []byte
		im = appendStringField(im, 1, img.Data)
		im = appendStringField(im, 2, img.MIME)
		msg = appendBytesField(msg, 10, im)
	}
	if wp.Turn.Thinking != "" {
		msg = appendStringField(msg, 11, wp.Turn.Thinking)
	}
	if len(wp.Turn.Signature) > 0 {
		msg = appendBytesField(msg, 12, wp.Turn.Signature)
	}
	if wp.Turn.SignatureType != "" {
		msg = appendStringField(msg, 18, wp.Turn.SignatureType)
	}
	return appendBytesField(dst, 3, msg)
}

// EncodeChatRequest encodes a ChatRequest and Identity into raw protobuf bytes
// (without the 5-byte Connect frame header).
func EncodeChatRequest(id Identity, req *ChatRequest) []byte {
	var out []byte
	out = appendClientMetadata(out, id)

	sys := req.SystemPrompt
	if strings.TrimSpace(sys) == "" {
		sys = emptySystemPromptPlaceholder
	}
	out = appendStringField(out, 2, sys)

	lastIdx := len(req.Prompts) - 1
	for i, wp := range req.Prompts {
		breakpoint := i == lastIdx || wp.Turn.CacheBreakpoint
		out = appendPrompt(out, wp, breakpoint)
	}

	out = appendVarintField(out, 7, 5)

	var cfg []byte
	cfg = appendVarintField(cfg, 1, 1)
	cfg = appendVarintField(cfg, 2, req.MaxTokens)
	cfg = appendVarintField(cfg, 3, 400)
	cfg = appendDoubleField(cfg, 5, 1.0)
	cfg = appendVarintField(cfg, 7, 40)
	// Matches Rust f64::from(0.95_f32) bit-for-bit.
	cfg = appendDoubleField(cfg, 8, float64(float32(0.95)))
	out = appendBytesField(out, 8, cfg)

	for _, tool := range req.Tools {
		var spec []byte
		spec = appendStringField(spec, 1, tool.Name)
		if tool.Description != "" {
			spec = appendStringField(spec, 2, tool.Description)
		}
		if tool.Parameters != "" {
			spec = appendStringField(spec, 3, tool.Parameters)
		}
		out = appendBytesField(out, 10, spec)
	}

	if req.ToolChoice != nil {
		var tc []byte
		if req.ToolChoice.Mode != "" {
			tc = appendStringField(tc, 1, req.ToolChoice.Mode)
		} else if req.ToolChoice.Tool != "" {
			tc = appendStringField(tc, 2, req.ToolChoice.Tool)
		}
		if len(tc) > 0 {
			out = appendBytesField(out, 12, tc)
		}
	}

	// System prompt cache breakpoint (field 13).
	var sysCache []byte
	sysCache = appendVarintField(sysCache, 1, cacheControlEphemeral)
	out = appendBytesField(out, 13, sysCache)

	var session []byte
	session = appendStringField(session, 1, req.CacheKey)
	if req.TurnIndex > 0 {
		session = appendVarintField(session, 2, req.TurnIndex)
	}
	session = appendVarintField(session, 3, 4)
	n := len(req.Prompts)
	if n > 0 && req.Prompts[n-1].Turn.Source == 1 && (req.TurnIndex == 0 || n < 2 || req.Prompts[n-2].Turn.Source != 1) {
		session = appendVarintField(session, 4, 14)
	}
	out = appendBytesField(out, 15, session)

	out = appendStringField(out, 16, req.CacheKey)
	out = appendVarintField(out, 20, 1)
	out = appendStringField(out, 21, req.ModelUID)
	out = appendStringField(out, 27, req.CacheKey)
	return out
}

// EncodeUserStatusRequest encodes a unary GetUserStatus request (no Connect envelope).
func EncodeUserStatusRequest(id Identity) []byte {
	return appendClientMetadata(nil, id)
}

// ErrInvalidProtobuf indicates a malformed or truncated protobuf payload.
var ErrInvalidProtobuf = errors.New("devin returned invalid protobuf payload")

// ParseChatFrame parses one GetChatMessage protobuf frame payload.
func ParseChatFrame(payload []byte) (ChatFrame, error) {
	var frame ChatFrame
	b := payload
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return ChatFrame{}, ErrInvalidProtobuf
		}
		b = b[n:]

		switch typ {
		case protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return ChatFrame{}, ErrInvalidProtobuf
			}
			b = b[m:]
			if num == 5 {
				val := v
				frame.StopReason = &val
			}
		case protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return ChatFrame{}, ErrInvalidProtobuf
			}
			b = b[m:]
			switch num {
			case 3:
				frame.Text = append(frame.Text, v...)
			case 6:
				frame.ToolCalls = append(frame.ToolCalls, parseToolCallDelta(v))
			case 7:
				frame.Usage = append(frame.Usage, parseUsageRecord(v))
			case 9:
				frame.Thinking = append(frame.Thinking, v...)
			case 10:
				frame.Signature = append(frame.Signature, v...)
			case 21:
				frame.SignatureType = string(v)
			}
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return ChatFrame{}, ErrInvalidProtobuf
			}
			b = b[m:]
		}
	}
	return frame, nil
}

func parseToolCallDelta(b []byte) ToolCallDelta {
	var call ToolCallDelta
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			break
		}
		b = b[n:]
		if typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				break
			}
			b = b[m:]
			switch num {
			case 1:
				call.ID = string(v)
			case 2:
				call.Name = string(v)
			case 3:
				call.Arguments = string(v)
			case 4:
				call.InvalidJSON = string(v)
			}
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			break
		}
		b = b[m:]
	}
	return call
}

func parseUsageRecord(b []byte) UsageRecord {
	var rec UsageRecord
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			break
		}
		b = b[n:]
		switch typ {
		case protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return rec
			}
			b = b[m:]
			val := v
			switch num {
			case 2:
				rec.InputTokens = &val
			case 3:
				rec.OutputTokens = &val
			case 4:
				rec.CacheWriteTokens = &val
			case 5:
				rec.CacheReadTokens = &val
			case 6:
				rec.APIProvider = &val
			case 13:
				rec.PlanBilledFlag = &val
			}
		case protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return rec
			}
			b = b[m:]
			if num == 9 {
				rec.ModelUID = string(v)
			}
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return rec
			}
			b = b[m:]
		}
	}
	return rec
}

// ParseUserStatus parses a unary GetUserStatus protobuf response.
func ParseUserStatus(data []byte) UserStatus {
	var status UserStatus
	user := findBytesField(data, 1)
	if len(user) == 0 {
		return status
	}
	if email := string(findBytesField(user, 7)); strings.Contains(email, "@") {
		status.Email = email
	}
	if partner := findBytesField(user, 37); len(partner) > 0 {
		status.ChatGPTPlanStatus = parsePartnerStatusText(partner)
	}
	plan := findBytesField(user, 13)
	if len(plan) == 0 {
		return status
	}
	b := plan
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			break
		}
		b = b[n:]
		switch typ {
		case protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return status
			}
			b = b[m:]
			switch num {
			case 1:
				status.Plan = string(findBytesField(v, 2))
			case 3:
				if sec, ok := findVarintField(v, 1); ok {
					val := sec
					status.PlanEnd = &val
				}
			}
		case protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return status
			}
			b = b[m:]
			val := v
			switch num {
			case 14:
				status.DailyRemainingPercent = &val
			case 15:
				status.WeeklyRemainingPercent = &val
			case 17:
				if v > 0 {
					status.DailyResetAt = &val
				}
			case 18:
				if v > 0 {
					status.WeeklyResetAt = &val
				}
			}
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return status
			}
			b = b[m:]
		}
	}
	return status
}

func findBytesField(b []byte, target protowire.Number) []byte {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil
		}
		b = b[n:]
		if typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil
			}
			if num == target {
				return v
			}
			b = b[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return nil
		}
		b = b[m:]
	}
	return nil
}

func findVarintField(b []byte, target protowire.Number) (uint64, bool) {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, false
		}
		b = b[n:]
		if typ == protowire.VarintType {
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0, false
			}
			if num == target {
				return v, true
			}
			b = b[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return 0, false
		}
		b = b[m:]
	}
	return 0, false
}

func parsePartnerStatusText(partner []byte) string {
	msg := findBytesField(partner, 3)
	if len(msg) == 0 {
		return ""
	}
	line := findBytesField(msg, 1)
	if len(line) == 0 {
		return ""
	}
	raw := string(findBytesField(line, 1))
	return strings.TrimSpace(stripMarkdownLinks(raw))
}

// stripMarkdownLinks converts "[Manage usage](https://chatgpt.com)" to "Manage usage".
func stripMarkdownLinks(text string) string {
	var out strings.Builder
	out.Grow(len(text))
	rest := text
	for {
		open := strings.IndexByte(rest, '[')
		if open < 0 {
			break
		}
		closeIdx := strings.Index(rest[open:], "](")
		if closeIdx < 0 {
			break
		}
		closeIdx += open
		end := strings.IndexByte(rest[closeIdx:], ')')
		if end < 0 {
			break
		}
		end += closeIdx
		out.WriteString(rest[:open])
		out.WriteString(rest[open+1 : closeIdx])
		rest = rest[end+1:]
	}
	out.WriteString(rest)
	return out.String()
}
