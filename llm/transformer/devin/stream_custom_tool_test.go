// 职责: 验证 custom tool（apply_patch / exec 等自由格式工具）边收边发，以及经 Responses inbound 后内容不重复、不丢字。
// 关联文件:
//   llm/transformer/devin/stream.go
//   llm/transformer/devin/custom_input.go
//   llm/transformer/devin/aggregate.go
//   llm/transformer/openai/responses/inbound_stream.go

package devin

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/streams"
	"github.com/looplj/axonhub/llm/transformer/openai/responses"
)

var customPatchRoutes = map[string]ToolRouteKV{
	"apply_patch": {WireName: "apply_patch", Name: "apply_patch", Custom: true},
}

// customCallFrames splits raw arguments into frames of n bytes at rune boundaries;
// only the first frame carries the call id and name, like Devin does.
func customCallFrames(t *testing.T, id, name, raw string, n int) []*httpclient.StreamEvent {
	t.Helper()
	events := []*httpclient.StreamEvent{frameEvent(t, ChatFrame{ToolCalls: []ToolCallDelta{{ID: id, Name: name}}})}
	var buf strings.Builder
	flush := func() {
		if buf.Len() > 0 {
			events = append(events, frameEvent(t, ChatFrame{ToolCalls: []ToolCallDelta{{Arguments: buf.String()}}}))
			buf.Reset()
		}
	}
	for _, r := range raw {
		buf.WriteRune(r)
		if buf.Len() >= n {
			flush()
		}
	}
	flush()
	return events
}

func wrapInput(t *testing.T, input string) string {
	t.Helper()
	b, err := json.Marshal(map[string]string{"input": input})
	require.NoError(t, err)
	return string(b)
}

const samplePatch = "*** Begin Patch\n*** Update File: a.go\n@@\n-\tfmt.Println(\"旧\\n\")\n+\tfmt.Println(\"新 😀\")\n*** End Patch\n"

func customInputOf(chunks []*llm.Response) string {
	var b strings.Builder
	for _, c := range chunks {
		for _, choice := range c.Choices {
			if choice.Delta == nil {
				continue
			}
			for _, tc := range choice.Delta.ToolCalls {
				if tc.ResponseCustomToolCall != nil {
					b.WriteString(tc.ResponseCustomToolCall.Input)
				}
			}
		}
	}
	return b.String()
}

// The first byte must reach the client as soon as the tool name is known, not after the whole call.
func TestStream_CustomToolIsStreamedBeforeEnd(t *testing.T) {
	p := newEventProcessor(streamOptions{model: "swe-2.1", routes: customPatchRoutes})
	events := customCallFrames(t, "c1", "apply_patch", wrapInput(t, samplePatch), 7)

	first, err := p.processEvent(events[0])
	require.NoError(t, err)
	require.Len(t, first, 1, "tool call must open as soon as its name arrives")
	require.Equal(t, "apply_patch", first[0].Choices[0].Delta.ToolCalls[0].ResponseCustomToolCall.Name)

	chunks := first
	withDelta := 0
	for _, ev := range events[1:] {
		out, err := p.processEvent(ev)
		require.NoError(t, err)
		if len(out) > 0 {
			withDelta++
		}
		chunks = append(chunks, out...)
	}
	require.Greater(t, withDelta, 5, "arguments must be forwarded while they arrive")
	require.Equal(t, samplePatch, customInputOf(chunks), "all input is delivered before the end frame")

	tail, err := p.processEvent(endEvent(nil))
	require.NoError(t, err)
	require.Empty(t, customInputOf(tail), "nothing is sent twice at the end")
	require.Equal(t, "tool_calls", *tail[len(tail)-1].Choices[0].FinishReason)
}

// End to end through the OpenAI Responses inbound used by Codex.
func TestStream_CustomToolThroughResponsesInbound(t *testing.T) {
	for _, size := range []int{1, 7, 1 << 20} {
		events := append(customCallFrames(t, "c1", "apply_patch", wrapInput(t, samplePatch), size), endEvent(nil))
		src := transformEventStream(streamOptions{model: "swe-2.1", routes: customPatchRoutes}, streams.SliceStream(events))
		out, err := responses.NewInboundTransformer().TransformStream(t.Context(), src)
		require.NoError(t, err)

		var deltas strings.Builder
		var done, item string
		for out.Next() {
			var ev struct {
				Type  string `json:"type"`
				Delta string `json:"delta"`
				Input string `json:"input"`
				Item  struct {
					Type  string `json:"type"`
					Input string `json:"input"`
				} `json:"item"`
			}
			if json.Unmarshal(out.Current().Data, &ev) != nil {
				continue
			}
			switch {
			case ev.Type == "response.custom_tool_call_input.delta":
				deltas.WriteString(ev.Delta)
			case ev.Type == "response.custom_tool_call_input.done":
				done = ev.Input
			case ev.Type == "response.output_item.done" && ev.Item.Type == "custom_tool_call":
				item = ev.Item.Input
			}
		}
		require.NoError(t, out.Err())
		require.Equal(t, samplePatch, deltas.String(), "deltas, frame size %d", size)
		require.Equal(t, samplePatch, done, "input.done, frame size %d", size)
		require.Equal(t, samplePatch, item, "output_item.done, frame size %d", size)
	}
}

// Whatever the frame boundaries are, the streamed text must equal the one-shot unwrap.
func TestCustomInputStream_MatchesUnwrapAtEverySplit(t *testing.T) {
	cases := map[string]string{
		"patch":              wrapInput(t, samplePatch),
		"empty":              `{"input":""}`,
		"no arguments":       ``,
		"empty object":       `{}`,
		"spaces":             " {\n \"input\" : \"a b\" } ",
		"escapes":            `{"input":"\"\\\/\b\f\n\r\t\u4f60\u0041"}`,
		"surrogate pair":     `{"input":"x\ud83d\ude00y"}`,
		"lone surrogates":    `{"input":"\ud83dz\ude00\ud83d\u0041\ud83d"}`,
		"extra key after":    `{"input":"a","timeout":1}`,
		"other key first":    `{"timeout":1,"input":"a"}`,
		"input is a number":  `{"input":42}`,
		"plain JSON string":  `"plain"`,
		"plain text":         "*** Begin Patch\n你好",
		"looks like a brace": `{ echo hi; }`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			want := unwrapCustomInput(raw)
			for size := 1; size <= len(raw)+1; size++ {
				var s customInputStream
				var got strings.Builder
				for end := size; ; end += size {
					got.WriteString(s.feed(raw[:min(end, len(raw))]))
					if end >= len(raw) {
						break
					}
				}
				rest, ok := s.finish(raw, false)
				require.True(t, ok, "size %d", size)
				got.WriteString(rest)
				require.Equal(t, want, got.String(), "size %d", size)
			}
		})
	}
}

func TestStream_CustomToolTruncatedAndMalformed(t *testing.T) {
	run := func(raw string, stop *uint64) (string, string, error) {
		p := newEventProcessor(streamOptions{model: "swe-2.1", routes: customPatchRoutes})
		events := customCallFrames(t, "c1", "apply_patch", raw, 5)
		events = append(events, frameEvent(t, ChatFrame{StopReason: stop}), endEvent(nil))
		var chunks []*llm.Response
		for _, ev := range events {
			out, err := p.processEvent(ev)
			if err != nil {
				return customInputOf(chunks), "", err
			}
			chunks = append(chunks, out...)
		}
		return customInputOf(chunks), *chunks[len(chunks)-1].Choices[0].FinishReason, nil
	}

	maxTokens := uint64(3)
	input, finish, err := run(`{"input":"*** Begin Patch\n*** Upd`, &maxTokens)
	require.NoError(t, err)
	require.Equal(t, "length", finish)
	require.Equal(t, "*** Begin Patch\n*** Upd", input, "a truncated call keeps the decoded text only")

	// The string was complete, only the closing brace is missing.
	input, _, err = run(`{"input":"*** Begin Patch"`, nil)
	require.NoError(t, err)
	require.Equal(t, "*** Begin Patch", input)

	// Broken in the middle after some text was sent: must not look like a success.
	_, _, err = run(`{"input":"*** Begin Patch\q oops"}`, nil)
	require.Error(t, err)

	// Broken right at the start: the raw wrapper must not be handed over as the patch.
	_, _, err = run(`{"input":"\q oops"}`, nil)
	require.Error(t, err)

	// Invalid escape must fail even when stop_reason indicates truncation.
	_, _, err = run(`{"input":"*** Begin Patch\q oops`, &maxTokens)
	require.Error(t, err)

	// Trailing garbage after a closed input string must be rejected.
	_, _, err = run(`{"input":"*** Begin Patch" trailing garbage`, nil)
	require.Error(t, err)

	// Truncated inside an extra field after a closed input string still keeps the decoded input.
	input, finish, err = run(`{"input":"*** Begin Patch","timeout":`, &maxTokens)
	require.NoError(t, err)
	require.Equal(t, "length", finish)
	require.Equal(t, "*** Begin Patch", input)

	// Incomplete wrapper prefix without truncation must not pass raw JSON fragments to the tool.
	_, _, err = run(`{"input":`, nil)
	require.Error(t, err)
}

func TestStream_CustomToolRouteEmptyNameFallsBackToWireName(t *testing.T) {
	routes := map[string]ToolRouteKV{
		"apply_patch": {WireName: "apply_patch", Name: "", Custom: true},
	}
	p := newEventProcessor(streamOptions{model: "swe-2.1", routes: routes})
	events := append(customCallFrames(t, "c1", "apply_patch", wrapInput(t, "patch-body"), 6), endEvent(nil))
	var chunks []*llm.Response
	for _, ev := range events {
		out, err := p.processEvent(ev)
		require.NoError(t, err)
		chunks = append(chunks, out...)
	}
	require.Equal(t, "patch-body", customInputOf(chunks))
	for _, c := range chunks {
		for _, ch := range c.Choices {
			if ch.Delta == nil {
				continue
			}
			for _, tc := range ch.Delta.ToolCalls {
				if tc.ResponseCustomToolCall != nil {
					require.Equal(t, "apply_patch", tc.ResponseCustomToolCall.Name)
				}
			}
		}
	}
}

func TestStream_UnnamedCallDoesNotSwallowLaterCalls(t *testing.T) {
	routes := map[string]ToolRouteKV{
		"apply_patch": customPatchRoutes["apply_patch"],
		"wait":        {WireName: "wait", Name: "wait"},
	}
	events := []*httpclient.StreamEvent{frameEvent(t, ChatFrame{ToolCalls: []ToolCallDelta{{ID: "c0", Arguments: `{}`}}})}
	events = append(events, customCallFrames(t, "c1", "apply_patch", wrapInput(t, samplePatch), 9)...)
	events = append(events, customCallFrames(t, "c2", "wait", `{"ms":10}`, 4)...)
	events = append(events, endEvent(nil))

	for _, strict := range []bool{false, true} {
		resp, _, err := aggregateEvents(streamOptions{model: "gpt-6.3-astra", strict: strict, planBilled: strict, routes: routes}, events)
		require.NoError(t, err)
		calls := resp.Choices[0].Message.ToolCalls
		require.Len(t, calls, 2)
		require.Equal(t, samplePatch, calls[0].ResponseCustomToolCall.Input)
		require.Equal(t, `{"ms":10}`, calls[1].Function.Arguments)
	}
}

func TestStream_CustomToolAggregationParallelAndStrictGate(t *testing.T) {
	routes := map[string]ToolRouteKV{
		"apply_patch": customPatchRoutes["apply_patch"],
		"wait":        {WireName: "wait", Name: "wait"},
	}
	opts := streamOptions{model: "gpt-6.3-astra", strict: true, planBilled: true, routes: routes}

	var events []*httpclient.StreamEvent
	events = append(events, customCallFrames(t, "c1", "apply_patch", wrapInput(t, samplePatch), 9)...)
	events = append(events, customCallFrames(t, "c2", "wait", `{"ms":10}`, 4)...)
	events = append(events, customCallFrames(t, "c3", "apply_patch", wrapInput(t, "second"), 3)...)

	// Strict gate: nothing leaves before the billing provider is known.
	p := newEventProcessor(opts)
	for _, ev := range events {
		out, err := p.processEvent(ev)
		require.NoError(t, err)
		require.Empty(t, out)
	}
	provider := ProviderChatGPTPlan
	gate := frameEvent(t, ChatFrame{Usage: []UsageRecord{{APIProvider: &provider}}})
	out, err := p.processEvent(gate)
	require.NoError(t, err)
	require.Equal(t, samplePatch+"second", customInputOf(out))

	resp, _, err := aggregateEvents(opts, append(events, gate, endEvent(nil)))
	require.NoError(t, err)
	calls := resp.Choices[0].Message.ToolCalls
	require.Len(t, calls, 3)
	require.Equal(t, samplePatch, calls[0].ResponseCustomToolCall.Input)
	require.Equal(t, `{"ms":10}`, calls[1].Function.Arguments)
	require.Nil(t, calls[1].ResponseCustomToolCall)
	require.Equal(t, "second", calls[2].ResponseCustomToolCall.Input)
	require.Equal(t, "c3", calls[2].ResponseCustomToolCall.CallID)
}
