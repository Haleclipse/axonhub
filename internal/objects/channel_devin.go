// 职责: 定义 Devin 渠道专有设置结构（回落模式、冷却时长、CLI 版本号、手动暂停状态）。
// 关联文件:
//   internal/objects/channel.go
//   internal/server/biz/channel_llm_devin.go
//   internal/server/biz/channel_settings.go
//   internal/server/gql/axonhub.graphql

package objects

import "time"

// ChannelDevinSettings stores Devin-specific channel options.
type ChannelDevinSettings struct {
	// FallbackMode is "strict" (default) or "lenient".
	FallbackMode string `json:"fallbackMode,omitempty"`
	// FallbackCooldownMinutes defaults to 20 minutes when <= 0.
	FallbackCooldownMinutes *int `json:"fallbackCooldownMinutes,omitempty"`
	// ClientVersion overrides the Devin CLI version reported in ClientMetadata.
	ClientVersion string `json:"clientVersion,omitempty"`
	// PausedUntil optionally pauses scheduling this channel manually until the timestamp.
	PausedUntil *time.Time `json:"pausedUntil,omitempty"`
	// PauseReason records why the channel was paused manually or by runtime checks.
	PauseReason string `json:"pauseReason,omitempty"`
}
