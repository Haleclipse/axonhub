// 职责: 定义 Devin 渠道公开模型目录、推理档位与 Devin model_uid 映射规则。
// 关联文件:
//   llm/transformer/devin/request.go
//   llm/transformer/devin/stream.go
// 注意事项:
//   swe-2.1 消耗 Devin 自身额度，不走关联的 ChatGPT 订阅，因此不执行 api_provider=87 检查。
//   带 -priority / -lightning 的变体不在 ChatGPT 订阅范围内，不予提供。

package devin

import (
	"slices"
	"strings"
)

const (
	// DefaultEffort is used when reasoning effort is omitted or unrecognized.
	DefaultEffort = "medium"
	// SWEMaxOutputTokens is the maximum output budget for swe-2.1.
	SWEMaxOutputTokens uint64 = 65536
	// DefaultMaxOutputTokens matches cpr-devin's default output token limit.
	DefaultMaxOutputTokens uint64 = 128000
	// DefaultClientVersion matches the Devin CLI version observed by cpr-devin 0.8.32.
	DefaultClientVersion = "3000.17.16"
)

// Models lists the public model IDs matching cpr-devin 0.8.32.
var Models = []string{
	"gpt-6.3-astra",
	"gpt-6.2-astra",
	"gpt-6-astra",
	"gpt-6.2-sol",
	"gpt-6.1-sol",
	"gpt-6-sol",
	"gpt-6.1-terra",
	"gpt-6-luna",
	"gpt-5.6-sol",
	"gpt-5.6-terra",
	"gpt-5.6-luna",
	"swe-2.1",
}

// modelsWithNone lists models that support the -none reasoning tier on Devin.
var modelsWithNone = []string{
	"gpt-6-sol",
	"gpt-6-luna",
	"gpt-5.6-sol",
	"gpt-5.6-terra",
	"gpt-5.6-luna",
}

// IsPlanModel reports whether the model is billed against the linked ChatGPT plan.
func IsPlanModel(model string) bool {
	return strings.HasPrefix(model, "gpt-")
}

// IsKnownModel reports whether model is in the supported Devin catalog.
func IsKnownModel(model string) bool {
	return slices.Contains(Models, model)
}

// SupportedEfforts returns the ordered reasoning effort tiers supported for model.
func SupportedEfforts(model string) []string {
	levels := make([]string, 0, 6)
	if slices.Contains(modelsWithNone, model) {
		levels = append(levels, "none")
	}
	return append(levels, "low", "medium", "high", "xhigh", "max")
}

// EffortSuffix maps a client reasoning effort string to Devin's UID suffix.
func EffortSuffix(model, effort string) string {
	switch strings.ToLower(strings.TrimSpace(effort)) {
	case "none":
		if slices.Contains(modelsWithNone, model) {
			return "none"
		}
		return "low"
	case "minimal", "low":
		return "low"
	case "high":
		return "high"
	case "xhigh":
		return "xhigh"
	case "max":
		return "max"
	default:
		return DefaultEffort
	}
}

// ModelUID maps an OpenAI-style model name and effort to Devin's wire UID
// (e.g. "gpt-6.3-astra" + "high" -> "gpt-6-3-astra-high").
func ModelUID(model, effort string) string {
	return strings.ReplaceAll(model, ".", "-") + "-" + EffortSuffix(model, effort)
}

func isKnownEffortSuffix(suffix string) bool {
	switch suffix {
	case "none", "low", "medium", "high", "xhigh", "max":
		return true
	default:
		return false
	}
}

// CanonicalModelFromUID maps a known Devin wire model_uid (such as
// "gpt-6-3-astra-xhigh" or "swe-2-1-high") back to its canonical catalog model ID
// (e.g. "gpt-6.3-astra" or "swe-2.1"). Unknown UIDs and non-standard variants
// (such as "-priority" or "-lightning") are returned unchanged so upstream model
// auditing still detects unexpected model substitutions.
func CanonicalModelFromUID(uid string) string {
	trimmed := strings.TrimSpace(uid)
	if trimmed == "" {
		return ""
	}
	for _, model := range Models {
		wirePrefix := strings.ReplaceAll(model, ".", "-")
		if trimmed == wirePrefix {
			return model
		}
		if suffix, ok := strings.CutPrefix(trimmed, wirePrefix+"-"); ok && isKnownEffortSuffix(suffix) {
			return model
		}
	}
	return trimmed
}
