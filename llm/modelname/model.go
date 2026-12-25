// Package modelname reads provider-reported model names from protocol metadata, never
// from synthesized llm.Response.Model values or arbitrary generated content.
package modelname

import (
	"mime"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tidwall/gjson"

	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/transformer/devin"
)

const maxModelBytes = 512

func validModel(value string) bool {
	return len(value) <= maxModelBytes && utf8.ValidString(value) && strings.TrimSpace(value) != "" &&
		strings.IndexFunc(value, unicode.IsControl) < 0
}

func jsonModel(body []byte, paths ...string) string {
	if !gjson.ValidBytes(body) {
		return ""
	}
	for _, path := range paths {
		value := gjson.GetBytes(body, path)
		if value.Type == gjson.String && validModel(value.String()) {
			return value.String()
		}
	}
	return ""
}

func devinFrameModelUID(body []byte) string {
	if !gjson.ValidBytes(body) {
		return ""
	}
	usage := gjson.GetBytes(body, "usage")
	if !usage.IsArray() {
		return ""
	}
	var uid string
	usage.ForEach(func(_, rec gjson.Result) bool {
		v := rec.Get("model_uid")
		if v.Type == gjson.String && validModel(v.String()) {
			uid = v.String()
			return false
		}
		return true
	})
	return uid
}

// FromResponse reads the model a non-streaming provider response reports.
// Chat-style protocols carry the name as top-level metadata, so the media type is
// not gated: relays that label a JSON body as text/event-stream (or send a
// malformed one) would otherwise lose a name that is conclusively present. The
// body still has to parse as JSON and hold the name on a known metadata path.
// Text-bearing endpoints keep the gate, because their body is generated content
// that may coincidentally be valid JSON.
func FromResponse(response *httpclient.Response, format llm.APIFormat) string {
	if response == nil || response.StatusCode >= 400 {
		return ""
	}
	if response.Request != nil && response.Request.APIFormat != "" {
		format = llm.APIFormat(response.Request.APIFormat)
	}
	if format == llm.APIFormatOpenAITranscription || format == llm.APIFormatOpenAITranslation {
		typ, _, err := mime.ParseMediaType(response.Headers.Get("Content-Type"))
		if err != nil || (typ != "application/json" && !strings.HasSuffix(typ, "+json")) {
			return ""
		}
	}
	return reportedModel(response.Body, format, "", false)
}

// FromEvent reads the model name reported in a provider stream event.
func FromEvent(event *httpclient.StreamEvent, format llm.APIFormat) string {
	if event == nil || event.IsBinaryAudioChunk() {
		return ""
	}
	return reportedModel(event.Data, format, event.Type, true)
}

func reportedModel(body []byte, format llm.APIFormat, eventType string, stream bool) string {
	if eventType == "" {
		eventType = gjson.GetBytes(body, "type").String()
	}
	switch format {
	case llm.APIFormatAnthropicMessage:
		if !stream {
			return jsonModel(body, "model")
		}
		if eventType == "message_start" {
			return jsonModel(body, "message.model")
		}
	case llm.APIFormatOpenAIResponse, llm.APIFormatOpenAIResponseWebSocket, llm.APIFormatOpenAIResponseCompact:
		if !stream {
			return jsonModel(body, "model")
		}
		switch eventType {
		case "response.created", "response.in_progress", "response.completed", "response.incomplete", "response.failed", "response.cancelled", "response.canceled":
			return jsonModel(body, "response.model")
		}
	case llm.APIFormatGeminiContents, llm.APIFormatGeminiEmbedding:
		return jsonModel(body, "modelVersion", "response.modelVersion")
	case llm.APIFormatGeminiInteractions:
		if !stream {
			return jsonModel(body, "model")
		}
		return jsonModel(body, "interaction.model")
	case llm.APIFormatCommandCodeGenerate:
		// Only the NDJSON finish-step part reports the provider model; the
		// non-stream body is aggregated by the transformer and carries the
		// requested model instead.
		if stream && eventType == "finish-step" {
			return jsonModel(body, "response.modelId")
		}
	case llm.APIFormatDevinChat:
		// The Connect decoder emits JSON frame events whose usage records carry
		// the upstream wire model_uid (e.g. "gpt-6-3-astra-xhigh"); aggregated
		// non-stream bodies carry the same upstream UID under devin.model_uid.
		// Known Devin catalog UIDs normalize back to their canonical model ID so
		// effort suffixes do not trigger false mismatch alerts.
		if !stream {
			if uid := jsonModel(body, "devin.model_uid"); uid != "" {
				return devin.CanonicalModelFromUID(uid)
			}
			return ""
		}
		if eventType == "frame" {
			if uid := devinFrameModelUID(body); uid != "" {
				return devin.CanonicalModelFromUID(uid)
			}
		}
	case llm.APIFormatAmpThread:
		if !stream {
			return jsonModel(body, "amp.model", "amp.raw_upstream_model")
		}
		if eventType == "amp.finish" {
			return jsonModel(body, "upstream_model", "raw_upstream_model")
		}
	case llm.APIFormatOpenAIChatCompletion, llm.APIFormatOpenAICompletion, llm.APIFormatOllamaChat:
		// Cline wraps an OpenAI-compatible response in a success/data envelope.
		if gjson.GetBytes(body, "success").Type == gjson.True {
			return jsonModel(body, "data.model")
		}
		return jsonModel(body, "model")
	case llm.APIFormatOpenAIDecisions:
		if !stream {
			return jsonModel(body, "model")
		}
	case llm.APIFormatOpenAIEmbedding, llm.APIFormatOpenAIModeration,
		llm.APIFormatOpenAIImageGeneration, llm.APIFormatOpenAIImageEdit,
		llm.APIFormatOpenAIImageVariation, llm.APIFormatTypeSafeSystemOne,
		llm.APIFormatOpenAITranscription, llm.APIFormatOpenAITranslation,
		llm.APIFormatOpenAIVideo, llm.APIFormatJinaEmbedding, llm.APIFormatJinaRerank,
		llm.APIFormatSeedanceVideo, llm.APIFormatZenmuxVideo:
		if !stream {
			return jsonModel(body, "model")
		}
	}
	return ""
}
