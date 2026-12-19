// 职责: 验证 Devin protobuf 编解码、Connect 帧拆分、设备指纹、uuidFromKey、GetUserStatus 解析与跨语言黄金向量一致性。
// 关联文件:
//   llm/transformer/devin/wire.go
//   llm/transformer/devin/connect.go
//   llm/transformer/devin/decoder.go

package devin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestUUIDFromKey_ParityWithRust(t *testing.T) {
	id := uuidFromKey("conv-1")
	require.Len(t, id, 36)
	require.Equal(t, byte('4'), id[14])
	require.Equal(t, id, uuidFromKey("conv-1"))
	require.NotEqual(t, id, uuidFromKey("conv-2"))

	// Independently verify against SHA-256[:16] with v4/RFC4122 bits matching cpr-devin src/ids.rs.
	sum := sha256.Sum256([]byte("conv-1"))
	var b [16]byte
	copy(b[:], sum[:16])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b[:])
	want := h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
	require.Equal(t, want, id)
}

func TestDeviceFingerprint_ShapeAndDeterminism(t *testing.T) {
	fp := DeviceFingerprint("account-1")
	require.Len(t, fp, 732)
	require.Equal(t, fp, DeviceFingerprint("account-1"))
	require.NotEqual(t, fp, DeviceFingerprint("account-2"))
	for _, c := range fp {
		require.True(t, (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))
	}
}

func TestEncodeChatRequest_EmptySystemAndFieldLayout(t *testing.T) {
	id := Identity{
		ClientVersion: DefaultClientVersion,
		Token:         "devin-session-token$t",
		OS:            "linux",
		Fingerprint:   "ab",
	}
	req := &ChatRequest{
		Model:        "gpt-6.3-astra",
		ModelUID:     "gpt-6-3-astra-high",
		SystemPrompt: "   ",
		Prompts: []WirePrompt{
			{ID: "m1", Turn: Turn{Source: 1, Text: "hi"}},
		},
		MaxTokens: 128000,
		CacheKey:  "ck-1",
		TurnIndex: 0,
	}

	raw := EncodeChatRequest(id, req)
	// Field 2 (system prompt) must be "." placeholder when input is blank.
	require.Equal(t, ".", string(findBytesField(raw, 2)))
	// Field 16 and 27 match cache_key, field 21 is model_uid.
	require.Equal(t, "ck-1", string(findBytesField(raw, 16)))
	require.Equal(t, "gpt-6-3-astra-high", string(findBytesField(raw, 21)))
	require.Equal(t, "ck-1", string(findBytesField(raw, 27)))
	// Field 1 (ClientMetadata) carries devin-cli, version, token, chisel, fingerprint.
	meta := findBytesField(raw, 1)
	require.Equal(t, "devin-cli", string(findBytesField(meta, 1)))
	require.Equal(t, DefaultClientVersion, string(findBytesField(meta, 2)))
	require.Equal(t, "devin-session-token$t", string(findBytesField(meta, 3)))
	require.Equal(t, "chisel", string(findBytesField(meta, 12)))
	require.Equal(t, "chisel", string(findBytesField(meta, 28)))
	require.Equal(t, "ab", string(findBytesField(meta, 31)))
	// Field 15 (session) sets 4=14 on turn 0 ending with user source=1.
	sess := findBytesField(raw, 15)
	v4, ok := findVarintField(sess, 4)
	require.True(t, ok)
	require.Equal(t, uint64(14), v4)
	// Field 8.8 matches Rust f64::from(0.95_f32).
	cfg := findBytesField(raw, 8)
	var f8 uint64
	for b := cfg; len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		require.Greater(t, n, 0)
		b = b[n:]
		if typ == protowire.Fixed64Type {
			val, m := protowire.ConsumeFixed64(b)
			require.Greater(t, m, 0)
			if num == 8 {
				f8 = val
			}
			b = b[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		b = b[m:]
	}
	require.Equal(t, math.Float64bits(float64(float32(0.95))), f8)
}

func TestParseUserStatus_MatchesRustFixture(t *testing.T) {
	var info []byte
	info = appendStringField(info, 2, "Max")
	var end []byte
	end = appendVarintField(end, 1, 1799999999)
	var plan []byte
	plan = appendBytesField(plan, 1, info)
	plan = appendBytesField(plan, 3, end)
	plan = appendVarintField(plan, 14, 80)
	plan = appendVarintField(plan, 15, 60)
	plan = appendVarintField(plan, 17, 1799000000)
	plan = appendVarintField(plan, 18, 1799500000)

	var line []byte
	line = appendStringField(line, 1, "You’re currently using your ChatGPT subscription. [Manage usage](https://chatgpt.com)")
	var msg []byte
	msg = appendBytesField(msg, 1, line)
	var partner []byte
	partner = appendVarintField(partner, 1, 1)
	partner = appendStringField(partner, 2, "Use your ChatGPT plan")
	partner = appendBytesField(partner, 3, msg)

	var user []byte
	user = appendStringField(user, 3, "Someone")
	user = appendStringField(user, 7, "user@example.com")
	user = appendBytesField(user, 13, plan)
	user = appendBytesField(user, 37, partner)

	resp := appendBytesField(nil, 1, user)
	status := ParseUserStatus(resp)
	require.Equal(t, "Max", status.Plan)
	require.Equal(t, "user@example.com", status.Email)
	require.Equal(t, "You’re currently using your ChatGPT subscription. Manage usage", status.ChatGPTPlanStatus)
	require.NotNil(t, status.DailyRemainingPercent)
	require.Equal(t, uint64(80), *status.DailyRemainingPercent)
	require.NotNil(t, status.WeeklyRemainingPercent)
	require.Equal(t, uint64(60), *status.WeeklyRemainingPercent)
}

func TestConnectDecoder_FramesAndErrors(t *testing.T) {
	// Build one normal frame carrying api_provider=87, model_uid, field 13=1, text; plus end-stream {}.
	var usage []byte
	usage = appendVarintField(usage, 2, 10)
	usage = appendVarintField(usage, 3, 5)
	usage = appendVarintField(usage, 6, ProviderChatGPTPlan)
	usage = appendStringField(usage, 9, "gpt-6-3-astra-high")
	usage = appendVarintField(usage, 13, 1)
	var protoFrame []byte
	protoFrame = appendBytesField(protoFrame, 7, usage)
	protoFrame = appendBytesField(protoFrame, 3, []byte("hello"))

	var wire bytes.Buffer
	wire.Write(encodeConnectFrame(protoFrame))
	wire.Write([]byte{connectFlagEndStream, 0, 0, 0, 2, '{', '}'})

	dec := newConnectDecoder(context.Background(), io.NopCloser(&wire))
	defer func() { _ = dec.Close() }()

	require.True(t, dec.Next())
	ev1 := dec.Current()
	require.Equal(t, eventTypeFrame, ev1.Type)
	// Valid UTF-8 text must serialize as a readable JSON string (not base64) for execution chunk logs.
	require.Contains(t, string(ev1.Data), `"text":"hello"`)
	require.Contains(t, string(ev1.Data), `"plan_billed_flag":1`)
	var decoded ChatFrame
	require.NoError(t, json.Unmarshal(ev1.Data, &decoded))
	require.Equal(t, "hello", string(decoded.Text))
	require.Len(t, decoded.Usage, 1)
	require.Equal(t, ProviderChatGPTPlan, *decoded.Usage[0].APIProvider)
	require.Equal(t, "gpt-6-3-astra-high", decoded.Usage[0].ModelUID)
	require.NotNil(t, decoded.Usage[0].PlanBilledFlag)
	require.Equal(t, uint64(1), *decoded.Usage[0].PlanBilledFlag)

	require.True(t, dec.Next())
	require.Equal(t, eventTypeEndStream, dec.Current().Type)
	require.False(t, dec.Next())
	require.NoError(t, dec.Err())

	// Malformed end-stream must emit an error event instead of clean EOF.
	bad := bytes.NewBuffer([]byte{connectFlagEndStream, 0, 0, 0, 3, 'b', 'a', 'd'})
	dec2 := newConnectDecoder(context.Background(), io.NopCloser(bad))
	defer func() { _ = dec2.Close() }()
	require.True(t, dec2.Next())
	require.Equal(t, eventTypeError, dec2.Current().Type)
	require.Contains(t, string(dec2.Current().Data), "malformed")

	// Unexpected compressed frame must emit a protocol error event.
	comp := bytes.NewBuffer([]byte{connectFlagCompressed, 0, 0, 0, 1, 0})
	dec3 := newConnectDecoder(context.Background(), io.NopCloser(comp))
	defer func() { _ = dec3.Close() }()
	require.True(t, dec3.Next())
	require.Equal(t, eventTypeError, dec3.Current().Type)
	require.Contains(t, string(dec3.Current().Data), "compressed")
}

func TestWireBytes_UTF8AndSplitBytesRoundTrip(t *testing.T) {
	// Empty frame omits empty wireBytes fields.
	emptyJSON, err := json.Marshal(ChatFrame{})
	require.NoError(t, err)
	require.Equal(t, `{}`, string(emptyJSON))

	// Valid UTF-8 serializes as plain readable JSON strings.
	utf8Frame := ChatFrame{
		Text:      []byte("你好, Devin!"),
		Thinking:  []byte("step 1"),
		Signature: []byte("sig-utf8"),
	}
	rawUTF8, err := json.Marshal(utf8Frame)
	require.NoError(t, err)
	require.Contains(t, string(rawUTF8), `"text":"你好, Devin!"`)
	require.Contains(t, string(rawUTF8), `"thinking":"step 1"`)
	require.Contains(t, string(rawUTF8), `"signature":"sig-utf8"`)

	var roundUTF8 ChatFrame
	require.NoError(t, json.Unmarshal(rawUTF8, &roundUTF8))
	require.Equal(t, []byte("你好, Devin!"), []byte(roundUTF8.Text))
	require.Equal(t, []byte("step 1"), []byte(roundUTF8.Thinking))
	require.Equal(t, []byte("sig-utf8"), []byte(roundUTF8.Signature))

	// Split UTF-8 bytes and raw binary payloads serialize as {"base64":"..."} and round-trip losslessly.
	splitRune := []byte("你")[:2]
	binSig := []byte{0xff, 0x00, 0xfe}
	binFrame := ChatFrame{Text: splitRune, Signature: binSig}
	rawBin, err := json.Marshal(binFrame)
	require.NoError(t, err)
	require.Contains(t, string(rawBin), `"base64"`)

	var roundBin ChatFrame
	require.NoError(t, json.Unmarshal(rawBin, &roundBin))
	require.Equal(t, splitRune, []byte(roundBin.Text))
	require.Equal(t, binSig, []byte(roundBin.Signature))
}

func TestCanonicalModelFromUID(t *testing.T) {
	require.Equal(t, "gpt-6.3-astra", CanonicalModelFromUID("gpt-6-3-astra-xhigh"))
	require.Equal(t, "gpt-6.3-astra", CanonicalModelFromUID("gpt-6-3-astra-medium"))
	require.Equal(t, "gpt-6-sol", CanonicalModelFromUID("gpt-6-sol-none"))
	require.Equal(t, "swe-2.1", CanonicalModelFromUID("swe-2-1-high"))
	require.Equal(t, "gpt-5.6-terra", CanonicalModelFromUID("gpt-5-6-terra-max"))
	// Non-standard variants and unknown models stay raw for mismatch detection.
	require.Equal(t, "gpt-6-3-astra-priority", CanonicalModelFromUID("gpt-6-3-astra-priority"))
	require.Equal(t, "unknown-model-high", CanonicalModelFromUID("unknown-model-high"))
	require.Equal(t, "", CanonicalModelFromUID("   "))
}
