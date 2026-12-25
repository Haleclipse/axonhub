// 职责: 测试 Amp 渠道 BaseURL 校验、配置归一化、多形式凭证解析及可选付费额度回落暂停逻辑。
// 关联文件:
//   internal/server/biz/channel_llm_amp.go
// 遵循的 Rules:
//   .agents/rules/go-general.md

package biz

import (
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/llm/transformer/amp"
)

func TestValidateAmpBaseURL(t *testing.T) {
	require.NoError(t, validateAmpBaseURL(""))
	require.NoError(t, validateAmpBaseURL("https://ampcode.com"))
	require.Error(t, validateAmpBaseURL("http://ampcode.com"))
	require.Error(t, validateAmpBaseURL("ftp://ampcode.com"))
}

func TestNormalizeAmpSettings(t *testing.T) {
	zero := 0
	settings := &objects.ChannelSettings{
		Amp: &objects.ChannelAmpSettings{
			Hostname:                "  Halley-MacbookPro  ",
			WorkspaceBase:           "  /User/Runner/WorkSpace  ",
			ClientVersion:           "  0.0.1  ",
			FallbackCooldownMinutes: &zero,
		},
	}
	normalizeAmpSettings(settings)
	require.Equal(t, "Halley-MacbookPro", settings.Amp.Hostname)
	require.Equal(t, "/User/Runner/WorkSpace", settings.Amp.WorkspaceBase)
	require.Equal(t, "0.0.1", settings.Amp.ClientVersion)
	require.Nil(t, settings.Amp.FallbackCooldownMinutes)
}

func TestAmpPauseRespectsProtectionSwitch(t *testing.T) {
	const channelID = 987654
	defer ClearAmpRuntimePause(channelID)

	SetAmpRuntimePause(channelID, time.Now().Add(10*time.Minute), amp.PauseReasonPaidCreditFallback)

	// Switch OFF (default): must NOT pause channel.
	chOff := &ent.Channel{
		ID:       channelID,
		Type:     channel.TypeAmp,
		Settings: &objects.ChannelSettings{Amp: &objects.ChannelAmpSettings{PreventPaidCreditFallback: lo.ToPtr(false)}},
	}
	require.False(t, IsAmpChannelPaused(chOff, time.Now()))

	// Switch ON: paused until cooldown expires.
	chOn := &ent.Channel{
		ID:       channelID,
		Type:     channel.TypeAmp,
		Settings: &objects.ChannelSettings{Amp: &objects.ChannelAmpSettings{PreventPaidCreditFallback: lo.ToPtr(true)}},
	}
	require.True(t, IsAmpChannelPaused(chOn, time.Now()))
	require.False(t, IsAmpChannelPaused(chOn, time.Now().Add(15*time.Minute)))
}
