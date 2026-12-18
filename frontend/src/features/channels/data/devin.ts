// 职责: 封装 Devin CLI PKCE 登录、ChatGPT 两段式关联/共享开关以及运行状态/暂停/恢复管理接口。
// 关联文件:
//   internal/server/api/devin.go
//   frontend/src/features/channels/components/devin-auth-panel.tsx
//   frontend/src/features/channels/hooks/use-oauth-flow.ts
import { apiRequest } from '@/lib/api-client';
import type { ProxyConfig } from '../hooks/use-oauth-flow';

export type DevinRuntimeSnapshot = {
  pausedUntil?: string;
  pauseReason?: string;
  chatgptPlan: number;
  devinCredits: number;
  otherProvider: number;
  aborted: number;
  lastProvider: number;
  lastAt?: string;
  lastFallbackAt?: string;
  gptRequests: number;
  gptInputTokens: number;
  gptCacheReadTokens: number;
  gptCacheWriteTokens: number;
  gptOutputTokens: number;
  gptCreditsMilli: number;
  gptSinceAt?: string;
};

export type DevinChannelStatus = {
  runtime: DevinRuntimeSnapshot;
  paused: boolean;
  manual_paused_until?: string | null;
  manual_pause_reason?: string;
  chatgpt_verified_until_ms?: number | null;
  now_ms: number;
};

export type DevinSharingStatus = {
  status?: string | null;
  error?: string | null;
  is_owner?: boolean | null;
};

export async function devinOAuthStart(): Promise<{ session_id: string; auth_url: string; expires_at_ms: number }> {
  return apiRequest('/admin/devin/oauth/start', {
    method: 'POST',
    body: {},
    requireAuth: true,
  });
}

export async function devinOAuthExchange(input: {
  session_id: string;
  input: string;
  proxy?: ProxyConfig;
}): Promise<{ token: string; user_id: string; user_name: string; email?: string }> {
  return apiRequest('/admin/devin/oauth/exchange', {
    method: 'POST',
    body: input,
    requireAuth: true,
  });
}

export async function getDevinChannelStatus(channelId: string): Promise<DevinChannelStatus> {
  return apiRequest(`/admin/devin/channels/${encodeURIComponent(channelId)}/status`, {
    method: 'GET',
    requireAuth: true,
  });
}

export async function pauseDevinChannel(channelId: string, minutes?: number): Promise<{ ok: boolean; paused_until: string }> {
  return apiRequest(`/admin/devin/channels/${encodeURIComponent(channelId)}/pause`, {
    method: 'POST',
    body: minutes ? { minutes } : {},
    requireAuth: true,
  });
}

export async function resumeDevinChannel(channelId: string): Promise<{ ok: boolean }> {
  return apiRequest(`/admin/devin/channels/${encodeURIComponent(channelId)}/resume`, {
    method: 'POST',
    body: {},
    requireAuth: true,
  });
}

export async function devinChatGPTVerifyStart(channelId: string): Promise<{ auth_url: string; expires_at_ms: number }> {
  return apiRequest(`/admin/devin/channels/${encodeURIComponent(channelId)}/chatgpt/verify/start`, {
    method: 'POST',
    body: {},
    requireAuth: true,
  });
}

export async function devinChatGPTVerifyFinish(
  channelId: string,
  pasted: string
): Promise<{ verified: boolean; verified_until_ms: number }> {
  return apiRequest(`/admin/devin/channels/${encodeURIComponent(channelId)}/chatgpt/verify/finish`, {
    method: 'POST',
    body: { pasted },
    requireAuth: true,
  });
}

export async function devinChatGPTLinkStart(channelId: string): Promise<{ auth_url: string; expires_at_ms: number }> {
  return apiRequest(`/admin/devin/channels/${encodeURIComponent(channelId)}/chatgpt/link/start`, {
    method: 'POST',
    body: {},
    requireAuth: true,
  });
}

export async function devinChatGPTLinkFinish(
  channelId: string,
  pasted: string
): Promise<{ linked: boolean; email?: string; sharing?: DevinSharingStatus }> {
  return apiRequest(`/admin/devin/channels/${encodeURIComponent(channelId)}/chatgpt/link/finish`, {
    method: 'POST',
    body: { pasted },
    requireAuth: true,
  });
}

export async function getDevinChatGPTSharing(channelId: string): Promise<DevinSharingStatus> {
  return apiRequest(`/admin/devin/channels/${encodeURIComponent(channelId)}/chatgpt/sharing`, {
    method: 'GET',
    requireAuth: true,
  });
}

export async function setDevinChatGPTSharing(channelId: string, enabled: boolean): Promise<{ ok: boolean; sharing: DevinSharingStatus }> {
  return apiRequest(`/admin/devin/channels/${encodeURIComponent(channelId)}/chatgpt/sharing`, {
    method: 'POST',
    body: { enabled },
    requireAuth: true,
  });
}
