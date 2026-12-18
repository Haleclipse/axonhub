// 职责: 提供 Devin 渠道的 PKCE 登录获取令牌、运行统计/手动暂停恢复，以及 ChatGPT 两段式关联操作面板。
// 关联文件:
//   frontend/src/features/channels/data/devin.ts
//   frontend/src/features/channels/components/devin-channel-settings.tsx
//   frontend/src/locales/en/channels.json
//   frontend/src/locales/zh-CN/channels.json
// 遵循的 Rules:
//   .agents/rules/frontend-general.md
//   .agents/rules/frontend-i18n.md
//   .agents/rules/frontend-ui.md
// 注意事项:
//   PKCE 登录在创建或编辑渠道时均可用；运行时状态、暂停恢复与 ChatGPT 关联仅在编辑已保存渠道（有 channelId）时显示。
//   所有敏感令牌与授权码仅在内存输入状态中流转，不写入日志或 localStorage。
import { useCallback, useEffect, useState } from 'react';
import { Copy, RefreshCw } from 'lucide-react';
import type { UseFormReturn } from 'react-hook-form';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { copyTextToClipboard } from '@/lib/clipboard';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  devinChatGPTLinkFinish,
  devinChatGPTLinkStart,
  devinChatGPTVerifyFinish,
  devinChatGPTVerifyStart,
  devinOAuthExchange,
  devinOAuthStart,
  getDevinChannelStatus,
  getDevinChatGPTSharing,
  pauseDevinChannel,
  resumeDevinChannel,
  setDevinChatGPTSharing,
  type DevinChannelStatus,
  type DevinSharingStatus,
} from '../data/devin';
import type { ProxyConfig } from '../hooks/use-oauth-flow';

interface DevinAuthPanelProps {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  form: UseFormReturn<any>;
  channelId?: string;
  proxyConfig?: ProxyConfig;
}

export function DevinAuthPanel({ form, channelId, proxyConfig }: DevinAuthPanelProps) {
  const { t } = useTranslation();

  // CLI PKCE login state
  const [pkceSession, setPkceSession] = useState<{ sessionId: string; authUrl: string } | null>(null);
  const [pkceInput, setPkceInput] = useState('');
  const [pkceBusy, setPkceBusy] = useState(false);

  // Runtime status & sharing (existing channels only)
  const [status, setStatus] = useState<DevinChannelStatus | null>(null);
  const [sharing, setSharing] = useState<DevinSharingStatus | null>(null);
  const [statusLoading, setStatusLoading] = useState(false);

  // ChatGPT link two-step state
  const [verifyUrl, setVerifyUrl] = useState('');
  const [verifyPasted, setVerifyPasted] = useState('');
  const [linkUrl, setLinkUrl] = useState('');
  const [linkPasted, setLinkPasted] = useState('');
  const [linkBusy, setLinkBusy] = useState(false);

  const loadStatus = useCallback(
    async (refresh = false) => {
      if (!channelId) return;
      setStatusLoading(true);
      try {
        const [st, sh] = await Promise.allSettled([
          getDevinChannelStatus(channelId, refresh),
          getDevinChatGPTSharing(channelId),
        ]);
        if (st.status === 'fulfilled') setStatus(st.value);
        if (sh.status === 'fulfilled') setSharing(sh.value);
      } finally {
        setStatusLoading(false);
      }
    },
    [channelId]
  );

  useEffect(() => {
    void loadStatus(false);
  }, [loadStatus]);

  const handlePKCEStart = async () => {
    setPkceBusy(true);
    try {
      const res = await devinOAuthStart();
      setPkceSession({ sessionId: res.session_id, authUrl: res.auth_url });
      setPkceInput('');
      toast.success(t('channels.dialogs.devin.pkce.started'));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.devin.errors.generic'));
    } finally {
      setPkceBusy(false);
    }
  };

  const handlePKCEExchange = async () => {
    if (!pkceSession || !pkceInput.trim()) return;
    setPkceBusy(true);
    try {
      const res = await devinOAuthExchange({
        session_id: pkceSession.sessionId,
        input: pkceInput.trim(),
        proxy: proxyConfig,
      });
      const existing = form.getValues('credentials.apiKeys');
      const normalized = Array.isArray(existing)
        ? existing
            .map((k: unknown) => (typeof k === 'string' ? k.trim() : ''))
            .filter((k: string) => k !== '' && k !== res.token)
        : [];
      const nextKeys = normalized.length <= 1 ? [res.token] : [res.token, ...normalized];
      form.setValue('credentials.apiKeys', nextKeys, { shouldDirty: true, shouldValidate: true });
      if (form.getValues('credentials.apiKey')) {
        form.setValue('credentials.apiKey', undefined, { shouldDirty: true });
      }
      setPkceSession(null);
      setPkceInput('');
      toast.success(t('channels.dialogs.devin.pkce.completed', { account: res.email || res.user_name || res.user_id }));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.devin.errors.generic'));
    } finally {
      setPkceBusy(false);
    }
  };

  const handlePause = async () => {
    if (!channelId) return;
    setStatusLoading(true);
    try {
      const mins = form.getValues('settings.devin.fallbackCooldownMinutes');
      await pauseDevinChannel(channelId, typeof mins === 'number' && mins > 0 ? mins : undefined);
      toast.success(t('channels.dialogs.devin.runtime.pausedToast'));
      await loadStatus();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.devin.errors.generic'));
    } finally {
      setStatusLoading(false);
    }
  };

  const handleResume = async () => {
    if (!channelId) return;
    setStatusLoading(true);
    try {
      await resumeDevinChannel(channelId);
      toast.success(t('channels.dialogs.devin.runtime.resumedToast'));
      await loadStatus();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.devin.errors.generic'));
    } finally {
      setStatusLoading(false);
    }
  };

  const handleVerifyStart = async () => {
    if (!channelId) return;
    setLinkBusy(true);
    try {
      const res = await devinChatGPTVerifyStart(channelId);
      setVerifyUrl(res.auth_url);
      setVerifyPasted('');
      toast.success(t('channels.dialogs.devin.chatgpt.verifyStarted'));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.devin.errors.generic'));
    } finally {
      setLinkBusy(false);
    }
  };

  const handleVerifyFinish = async () => {
    if (!channelId || !verifyPasted.trim()) return;
    setLinkBusy(true);
    try {
      await devinChatGPTVerifyFinish(channelId, verifyPasted.trim());
      setVerifyUrl('');
      setVerifyPasted('');
      toast.success(t('channels.dialogs.devin.chatgpt.verifiedToast'));
      await loadStatus();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.devin.errors.generic'));
    } finally {
      setLinkBusy(false);
    }
  };

  const handleLinkStart = async () => {
    if (!channelId) return;
    setLinkBusy(true);
    try {
      const res = await devinChatGPTLinkStart(channelId);
      setLinkUrl(res.auth_url);
      setLinkPasted('');
      toast.success(t('channels.dialogs.devin.chatgpt.linkStarted'));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.devin.errors.generic'));
    } finally {
      setLinkBusy(false);
    }
  };

  const handleLinkFinish = async () => {
    if (!channelId || !linkPasted.trim()) return;
    setLinkBusy(true);
    try {
      const res = await devinChatGPTLinkFinish(channelId, linkPasted.trim());
      setLinkUrl('');
      setLinkPasted('');
      if (res.sharing) setSharing(res.sharing);
      toast.success(t('channels.dialogs.devin.chatgpt.linkedToast', { email: res.email || '' }));
      await loadStatus();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.devin.errors.generic'));
    } finally {
      setLinkBusy(false);
    }
  };

  const handleEnableSharing = async () => {
    if (!channelId) return;
    setLinkBusy(true);
    try {
      const res = await setDevinChatGPTSharing(channelId, true);
      setSharing(res.sharing);
      toast.success(t('channels.dialogs.devin.chatgpt.sharingEnabled'));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.devin.errors.generic'));
    } finally {
      setLinkBusy(false);
    }
  };

  const verified = Boolean(status?.chatgpt_verified_until_ms && status.chatgpt_verified_until_ms > status.now_ms);
  const credits = status ? status.runtime.gptCreditsMilli / 1000 : 0;
  const todayUsage = status?.runtime.gptToday;
  const todayCredits = todayUsage ? todayUsage.creditsMilli / 1000 : 0;

  return (
    <div className='space-y-4 border-t pt-4'>
      {/* CLI PKCE Login */}
      <div className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
        <div className='text-sm font-medium md:col-span-2 md:pt-2 md:text-right'>{t('channels.dialogs.devin.pkce.title')}</div>
        <div className='space-y-2 md:col-span-6'>
          <div className='flex flex-wrap items-center gap-2'>
            <Button type='button' variant='outline' size='sm' disabled={pkceBusy} onClick={() => void handlePKCEStart()}>
              {pkceSession ? t('channels.dialogs.devin.pkce.regenerate') : t('channels.dialogs.devin.pkce.start')}
            </Button>
            <span className='text-muted-foreground text-xs'>{t('channels.dialogs.devin.pkce.description')}</span>
          </div>
          {pkceSession && (
            <div className='bg-muted/40 space-y-2 rounded-md border p-3'>
              <div className='flex items-center gap-2'>
                <Input readOnly value={pkceSession.authUrl} className='font-mono text-xs' />
                <Button type='button' variant='outline' size='icon' onClick={() => void copyTextToClipboard(pkceSession.authUrl)}>
                  <Copy className='h-4 w-4' />
                </Button>
              </div>
              <div className='flex items-center gap-2'>
                <Input
                  value={pkceInput}
                  onChange={(e) => setPkceInput(e.target.value)}
                  placeholder={t('channels.dialogs.devin.pkce.pastePlaceholder')}
                  autoComplete='off'
                  spellCheck={false}
                  className='font-mono text-xs'
                />
                <Button type='button' size='sm' disabled={pkceBusy || !pkceInput.trim()} onClick={() => void handlePKCEExchange()}>
                  {t('channels.dialogs.devin.pkce.finish')}
                </Button>
              </div>
            </div>
          )}
        </div>
      </div>

      {/* Existing-channel runtime stats & ChatGPT link */}
      {channelId && (
        <>
          <div className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <div className='text-sm font-medium md:col-span-2 md:pt-2 md:text-right'>{t('channels.dialogs.devin.runtime.title')}</div>
            <div className='space-y-2 md:col-span-6'>
              <div className='flex flex-wrap items-center gap-2'>
                <Button type='button' variant='outline' size='sm' disabled={statusLoading} onClick={() => void loadStatus(true)}>
                  <RefreshCw className='mr-1.5 h-3.5 w-3.5' />
                  {t('channels.dialogs.devin.runtime.refresh')}
                </Button>
                {status?.paused ? (
                  <Button type='button' variant='outline' size='sm' disabled={statusLoading} onClick={() => void handleResume()}>
                    {t('channels.dialogs.devin.runtime.resume')}
                  </Button>
                ) : (
                  <Button type='button' variant='outline' size='sm' disabled={statusLoading} onClick={() => void handlePause()}>
                    {t('channels.dialogs.devin.runtime.pause')}
                  </Button>
                )}
              </div>
              {status && (
                <div className='bg-muted/40 space-y-1 rounded-md border p-3 text-xs'>
                  {(status.runtime.plan || status.runtime.chatgptPlanStatus) && (
                    <div>
                      {t('channels.dialogs.devin.runtime.planSummary', {
                        plan: status.runtime.plan || '-',
                        chatgptStatus: status.runtime.chatgptPlanStatus || '-',
                      })}
                    </div>
                  )}
                  <div>
                    {t('channels.dialogs.devin.runtime.routingSummary', {
                      plan: status.runtime.chatgptPlan,
                      fallback: status.runtime.devinCredits,
                      aborted: status.runtime.aborted,
                    })}
                  </div>
                  {todayUsage && todayUsage.requests > 0 && (
                    <div>
                      {t('channels.dialogs.devin.runtime.gptTodaySummary', {
                        requests: todayUsage.requests,
                        credits: todayCredits.toFixed(1),
                        usd: (todayCredits * 0.04).toFixed(2),
                      })}
                    </div>
                  )}
                  {status.runtime.gptRequests > 0 && (
                    <div>
                      {t('channels.dialogs.devin.runtime.gptSummary', {
                        requests: status.runtime.gptRequests,
                        credits: credits.toFixed(1),
                        usd: (credits * 0.04).toFixed(2),
                      })}
                    </div>
                  )}
                  {((status.runtime.failures ?? 0) > 0 || status.runtime.lastError) && (
                    <div className='text-muted-foreground'>
                      {t('channels.dialogs.devin.runtime.failuresSummary', {
                        failures: status.runtime.failures ?? 0,
                        error: status.runtime.lastError || '-',
                      })}
                    </div>
                  )}
                  {status.paused && (
                    <div className='text-destructive'>
                      {t('channels.dialogs.devin.runtime.pausedState', {
                        reason: status.runtime.pauseReason || status.manual_pause_reason || 'paused',
                      })}
                    </div>
                  )}
                </div>
              )}
            </div>
          </div>

          <div className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <div className='text-sm font-medium md:col-span-2 md:pt-2 md:text-right'>{t('channels.dialogs.devin.chatgpt.title')}</div>
            <div className='space-y-3 md:col-span-6'>
              <div className='text-muted-foreground text-xs'>
                {t('channels.dialogs.devin.chatgpt.sharingStatus', {
                  status: sharing?.error || sharing?.status || t('channels.dialogs.devin.chatgpt.unknown'),
                })}
              </div>
              <p className='text-muted-foreground text-xs'>{t('channels.dialogs.devin.chatgpt.hint')}</p>

              {/* Step 1: Verify via Google */}
              <div className='bg-muted/40 space-y-2 rounded-md border p-3'>
                <div className='flex flex-wrap items-center justify-between gap-2 text-xs font-medium'>
                  <span>
                    {verified ? t('channels.dialogs.devin.chatgpt.step1Verified') : t('channels.dialogs.devin.chatgpt.step1Title')}
                  </span>
                  <Button type='button' variant='outline' size='sm' disabled={linkBusy} onClick={() => void handleVerifyStart()}>
                    {t('channels.dialogs.devin.chatgpt.generateLink')}
                  </Button>
                </div>
                {verifyUrl && (
                  <>
                    <div className='flex items-center gap-2'>
                      <Input readOnly value={verifyUrl} className='font-mono text-xs' />
                      <Button type='button' variant='outline' size='icon' onClick={() => void copyTextToClipboard(verifyUrl)}>
                        <Copy className='h-4 w-4' />
                      </Button>
                    </div>
                    <div className='flex items-center gap-2'>
                      <Input
                        value={verifyPasted}
                        onChange={(e) => setVerifyPasted(e.target.value)}
                        placeholder={t('channels.dialogs.devin.chatgpt.callbackPlaceholder')}
                        autoComplete='off'
                        spellCheck={false}
                        className='font-mono text-xs'
                      />
                      <Button type='button' size='sm' disabled={linkBusy || !verifyPasted.trim()} onClick={() => void handleVerifyFinish()}>
                        {t('channels.dialogs.devin.chatgpt.completeVerify')}
                      </Button>
                    </div>
                  </>
                )}
              </div>

              {/* Step 2: Link ChatGPT */}
              <div className='bg-muted/40 space-y-2 rounded-md border p-3'>
                <div className='flex flex-wrap items-center justify-between gap-2 text-xs font-medium'>
                  <span>{t('channels.dialogs.devin.chatgpt.step2Title')}</span>
                  <Button type='button' variant='outline' size='sm' disabled={linkBusy || !verified} onClick={() => void handleLinkStart()}>
                    {t('channels.dialogs.devin.chatgpt.generateLink')}
                  </Button>
                </div>
                {linkUrl && (
                  <>
                    <div className='flex items-center gap-2'>
                      <Input readOnly value={linkUrl} className='font-mono text-xs' />
                      <Button type='button' variant='outline' size='icon' onClick={() => void copyTextToClipboard(linkUrl)}>
                        <Copy className='h-4 w-4' />
                      </Button>
                    </div>
                    <div className='flex items-center gap-2'>
                      <Input
                        value={linkPasted}
                        onChange={(e) => setLinkPasted(e.target.value)}
                        placeholder={t('channels.dialogs.devin.chatgpt.callbackPlaceholder')}
                        autoComplete='off'
                        spellCheck={false}
                        className='font-mono text-xs'
                      />
                      <Button type='button' size='sm' disabled={linkBusy || !linkPasted.trim()} onClick={() => void handleLinkFinish()}>
                        {t('channels.dialogs.devin.chatgpt.completeLink')}
                      </Button>
                    </div>
                  </>
                )}
              </div>

              <Button type='button' variant='outline' size='sm' disabled={linkBusy} onClick={() => void handleEnableSharing()}>
                {t('channels.dialogs.devin.chatgpt.enableSharing')}
              </Button>
            </div>
          </div>
        </>
      )}
    </div>
  );
}
