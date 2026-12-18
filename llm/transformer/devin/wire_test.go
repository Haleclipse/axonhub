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
	// Build one normal frame carrying api_provider=87, model_uid, text; plus end-stream {}.
	var usage []byte
	usage = appendVarintField(usage, 2, 10)
	usage = appendVarintField(usage, 3, 5)
	usage = appendVarintField(usage, 6, ProviderChatGPTPlan)
	usage = appendStringField(usage, 9, "gpt-6-3-astra-high")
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
	var decoded ChatFrame
	require.NoError(t, json.Unmarshal(ev1.Data, &decoded))
	require.Equal(t, "hello", string(decoded.Text))
	require.Len(t, decoded.Usage, 1)
	require.Equal(t, ProviderChatGPTPlan, *decoded.Usage[0].APIProvider)
	require.Equal(t, "gpt-6-3-astra-high", decoded.Usage[0].ModelUID)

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
