// 职责: 定义 Amp 渠道协议默认常量、内置回退模型列表与 RivetKit 网关端点选择函数。
// 关联文件:
//   llm/transformer/amp/auth.go
//   llm/transformer/amp/client.go
//   llm/transformer/amp/session.go
//   llm/transformer/amp/outbound.go
// 遵循的 Rules:
//   .agents/rules/go-general.md
// 注意事项:
//   Hostname 与工作区路径默认对齐 macOS 形态（Halley-MacbookPro + darwin/arm64 + /User/Runner/WorkSpace/{YYYY-MM-DD}），
//   用于 Amp Web UI 侧边栏按日期分组与 Runner 显示，不创建真实的 Amp Project 仓库。

package amp

import "strings"

const (
	DefaultBaseURL       = "https://ampcode.com"
	DefaultCLIVersion    = "0.0.1798171249-g3ab116"
	DefaultHostname      = "Halley-MacbookPro"
	DefaultUsername      = "halley"
	DefaultWorkspaceBase = "/User/Runner/WorkSpace"
	DefaultOS            = "darwin"
	DefaultCPUArch       = "arm64"
	DefaultOSVersion     = "24.4.0"

	// RivetKit publishable tokens extracted from Amp CLI bundle.
	ProdRivetToken    = "pk_9tm4qz3zrMerdZXTlBRLRsmJIzSQIPH24meKBqiL6vVpscTvc4w1YPiBgymXf9Az"
	StagingRivetToken = "lq36zI3tZy5CSZjGUcVUSuJbUpwEQCcuZ8kC9kgbXdhTZeQ5KjQYziwLUNWDJnsP"

	// DefaultFallbackCooldown is the pause duration when paid-credit fallback protection is enabled.
	DefaultFallbackCooldownMinutes = 20

	// PauseReasonPaidCreditFallback records that paid Amp credits were consumed while protection was on.
	PauseReasonPaidCreditFallback = "paid_credit_fallback"
)

// DefaultUserAgent returns the Amp CLI User-Agent for the given CLI version.
func DefaultUserAgent(clientVersion string) string {
	v := strings.TrimSpace(clientVersion)
	if v == "" {
		v = DefaultCLIVersion
	}
	return "Amp-CLI/" + v
}

// RivetTokenForURL returns the RivetKit publishable token matching baseURL.
func RivetTokenForURL(baseURL string) string {
	if strings.Contains(strings.ToLower(baseURL), "ampcode.com") {
		return ProdRivetToken
	}
	return StagingRivetToken
}

// BuiltInDefaultModels lists curated Amp provider/model IDs used as defaults or fallback
// when live model discovery cannot be performed yet (e.g. before credentials are filled).
func BuiltInDefaultModels() []string {
	return []string{
		"anthropic/claude-opus-5-5",
		"anthropic/claude-opus-5-6",
		"anthropic/claude-sonnet-5-5",
		"anthropic/claude-sonnet-5-6",
		"anthropic/claude-haiku-5-5",
		"openai/gpt-6.3-astra",
		"openai/gpt-6.2-astra",
		"openai/gpt-6-astra",
		"openai/gpt-6.2-sol",
		"openai/gpt-6.1-sol",
		"openai/gpt-6-luna",
		"google-vertex/gemini-4-neon",
		"google-vertex/gemini-4-carbon",
		"zhipuai/glm-5.4",
		"zhipuai/glm-5.3-flash",
		"deepseek/deepseek-v4.1-flash",
		"xai/grok-4.7",
	}
}
