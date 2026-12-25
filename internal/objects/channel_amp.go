// 职责: 定义 Amp 渠道专有设置结构（主机名、工作区路径前缀、CLI 版本号、订阅回落保护开关及费用/上下文记录开关）。
// 关联文件:
//   internal/objects/channel.go
//   internal/server/biz/channel_llm_amp.go
//   internal/server/biz/channel_settings.go
//   internal/server/gql/axonhub.graphql
// 遵循的 Rules:
//   .agents/rules/ent-graphql.md

package objects

// ChannelAmpSettings stores Amp-specific channel options.
type ChannelAmpSettings struct {
	// Hostname overrides the hostname reported in executor_bootstrap (default "Halley-MacbookPro").
	Hostname string `json:"hostname,omitempty"`
	// WorkspaceBase overrides the base workspace path combined with {YYYY-MM-DD} (default "/User/Runner/WorkSpace").
	WorkspaceBase string `json:"workspaceBase,omitempty"`
	// ClientVersion overrides the Amp CLI version reported in headers and bootstrap metadata.
	ClientVersion string `json:"clientVersion,omitempty"`
	// PreventPaidCreditFallback pauses the channel temporarily if paid Amp credits are billed (default false).
	PreventPaidCreditFallback *bool `json:"preventPaidCreditFallback,omitempty"`
	// FallbackCooldownMinutes configures the pause window when PreventPaidCreditFallback triggers (default 20).
	FallbackCooldownMinutes *int `json:"fallbackCooldownMinutes,omitempty"`
	// IncludeCostInfo fetches threadDisplayCostInfo after each turn to record billing route and cost details (default true).
	IncludeCostInfo *bool `json:"includeCostInfo,omitempty"`
	// IncludeContextAnalysis fetches GET /context-analysis after each turn to record context breakdown (default false).
	IncludeContextAnalysis *bool `json:"includeContextAnalysis,omitempty"`
}
