// 职责: 封装 Amp 渠道管理员 PKCE OAuth 启动与换票请求。
// 关联文件:
//   internal/server/api/amp.go
//   frontend/src/features/channels/components/amp-channel-settings.tsx
//   frontend/src/features/channels/hooks/use-oauth-flow.ts
// 遵循的 Rules:
//   .agents/rules/frontend-general.md
import { apiRequest } from '@/lib/api-client';
import type { ProxyConfig } from '../hooks/use-oauth-flow';

export interface AmpOAuthStartInput {
  base_url?: string;
  proxy?: ProxyConfig;
}

export interface AmpOAuthStartResult {
  session_id: string;
  auth_url: string;
}

export interface AmpOAuthExchangeInput {
  session_id: string;
  callback_url: string;
  proxy?: ProxyConfig;
}

export interface AmpOAuthExchangeResult {
  credentials: string;
  email?: string;
}

export async function ampOAuthStart(input: AmpOAuthStartInput = {}): Promise<AmpOAuthStartResult> {
  return apiRequest('/admin/amp/oauth/start', {
    method: 'POST',
    body: input,
    requireAuth: true,
  });
}

export async function ampOAuthExchange(input: AmpOAuthExchangeInput): Promise<AmpOAuthExchangeResult> {
  return apiRequest('/admin/amp/oauth/exchange', {
    method: 'POST',
    body: input,
    requireAuth: true,
  });
}
