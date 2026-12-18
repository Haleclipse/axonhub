// 职责: 封装 Devin CLI PKCE 登录、ChatGPT 两段式关联/共享开关以及运行状态/暂停/恢复管理接口。
// 关联文件:
//   internal/server/api/devin.go
//   frontend/src/features/channels/components/devin-auth-panel.tsx
//   frontend/src/features/channels/hooks/use-oauth-flow.ts
import { apiRequest } from '@/lib/api-client';
import { extractNumberID } from '@/lib/utils';
import type { ProxyConfig } from '../hooks/use-oauth-flow';

const channelSegment = (channelId: string) => encodeURIComponent(extractNumberID(channelId) || channelId);

export type DevinGPTUsage = {
  requests: number;
  inputTokens: number;
  cacheReadTokens: number;
  cacheWriteTokens: number;
  outputTokens: number;
  creditsMilli: number;
};

export type DevinRuntimeSnapshot = {
  pausedUntil?: string;
  pauseReason?: string;
  plan?: string;
  chatgptPlanStatus?: string;
  chatgptPlan: number;
  devinCredits: number;
  otherProvider: number;
  unknownProvider?: number;
  devinModels?: number;
  aborted: number;
  failures?: number;
  lastError?: string;
  lastErrorAt?: string;
  lastProvider: number;
  lastAt?: string;
  lastFallbackAt?: string;
  gptRequests: number;
  gptInputTokens: number;
  gptCacheReadTokens: number;
  gptCacheWriteTokens: number;
  gptOutputTokens: number;
  gptCreditsMilli: number;
  gptToday?: DevinGPTUsage;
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

export async function getDevinChannelStatus(channelId: string, refresh = false): Promise<DevinChannelStatus> {
  const query = refresh ? '?refresh=1' : '';
  return apiRequest(`/admin/devin/channels/${channelSegment(channelId)}/status${query}`, {
    method: 'GET',
    requireAuth: true,
  });
}

export async function pauseDevinChannel(channelId: string, minutes?: number): Promise<{ ok: boolean; paused_until: string }> {
  return apiRequest(`/admin/devin/channels/${channelSegment(channelId)}/pause`, {
    method: 'POST',
    body: minutes ? { minutes } : {},
    requireAuth: true,
  });
}

export async function resumeDevinChannel(channelId: string): Promise<{ ok: boolean }> {
  return apiRequest(`/admin/devin/channels/${channelSegment(channelId)}/resume`, {
    method: 'POST',
    body: {},
    requireAuth: true,
  });
}

export async function devinChatGPTVerifyStart(channelId: string): Promise<{ auth_url: string; expires_at_ms: number }> {
  return apiRequest(`/admin/devin/channels/${channelSegment(channelId)}/chatgpt/verify/start`, {
    method: 'POST',
    body: {},
    requireAuth: true,
  });
}

export async function devinChatGPTVerifyFinish(
  channelId: string,
  pasted: string
): Promise<{ verified: boolean; verified_until_ms: number }> {
  return apiRequest(`/admin/devin/channels/${channelSegment(channelId)}/chatgpt/verify/finish`, {
    method: 'POST',
    body: { pasted },
    requireAuth: true,
  });
}

export async function devinChatGPTLinkStart(channelId: string): Promise<{ auth_url: string; expires_at_ms: number }> {
  return apiRequest(`/admin/devin/channels/${channelSegment(channelId)}/chatgpt/link/start`, {
    method: 'POST',
    body: {},
    requireAuth: true,
  });
}

export async function devinChatGPTLinkFinish(
  channelId: string,
  pasted: string
): Promise<{ linked: boolean; email?: string; sharing?: DevinSharingStatus }> {
  return apiRequest(`/admin/devin/channels/${channelSegment(channelId)}/chatgpt/link/finish`, {
    method: 'POST',
    body: { pasted },
    requireAuth: true,
  });
}

export async function getDevinChatGPTSharing(channelId: string): Promise<DevinSharingStatus> {
  return apiRequest(`/admin/devin/channels/${channelSegment(channelId)}/chatgpt/sharing`, {
    method: 'GET',
    requireAuth: true,
  });
}

export async function setDevinChatGPTSharing(channelId: string, enabled: boolean): Promise<{ ok: boolean; sharing: DevinSharingStatus }> {
  return apiRequest(`/admin/devin/channels/${channelSegment(channelId)}/chatgpt/sharing`, {
    method: 'POST',
    body: { enabled },
    requireAuth: true,
  });
}
