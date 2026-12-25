// 职责: 在渠道编辑弹窗中渲染 Amp 专属配置（PKCE OAuth 登录换票、Runner 主机名、日期工作区路径、费用/上下文记录及可选订阅回落保护开关）。
// 关联文件:
//   frontend/src/features/channels/components/channels-action-dialog.tsx
//   frontend/src/features/channels/data/amp.ts
//   frontend/src/features/channels/data/schema.ts
//   frontend/src/locales/en/channels.json
//   frontend/src/locales/zh-CN/channels.json
// 遵循的 Rules:
//   .agents/rules/frontend-general.md
//   .agents/rules/frontend-i18n.md
//   .agents/rules/frontend-ui.md
// 注意事项:
//   PKCE 登录在创建与编辑渠道时均可用，同时保留手动在 API Key 框粘贴 OAuth JSON、secrets.json、Refresh Token 或 sgamp_* 密钥的能力。
//   授权链接生成与换票均会透传当前表单的 baseURL 与代理配置。
import { useState } from 'react';
import { Copy, ExternalLink } from 'lucide-react';
import type { UseFormReturn } from 'react-hook-form';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { copyTextToClipboard } from '@/lib/clipboard';
import { Button } from '@/components/ui/button';
import { FormControl, FormDescription, FormField, FormItem, FormLabel, FormMessage } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { Switch } from '@/components/ui/switch';
import { ampOAuthExchange, ampOAuthStart } from '../data/amp';
import type { ProxyConfig } from '../hooks/use-oauth-flow';

interface AmpChannelSettingsProps {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  form: UseFormReturn<any>;
  proxyConfig?: ProxyConfig;
}

export function AmpChannelSettings({ form, proxyConfig }: AmpChannelSettingsProps) {
  const { t } = useTranslation();

  const [pkceSession, setPkceSession] = useState<{ sessionId: string; authUrl: string } | null>(null);
  const [pkceCallbackInput, setPkceCallbackInput] = useState('');
  const [pkceBusy, setPkceBusy] = useState(false);

  const preventPaidCreditFallback = Boolean(form.watch('settings.amp.preventPaidCreditFallback'));

  const handlePKCEStart = async () => {
    setPkceBusy(true);
    try {
      const baseUrl = String(form.getValues('baseURL') || '').trim() || undefined;
      const res = await ampOAuthStart({
        base_url: baseUrl,
        proxy: proxyConfig,
      });
      setPkceSession({ sessionId: res.session_id, authUrl: res.auth_url });
      setPkceCallbackInput('');
      toast.success(t('channels.dialogs.amp.pkce.started'));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.amp.errors.generic'));
    } finally {
      setPkceBusy(false);
    }
  };

  const handlePKCEExchange = async () => {
    if (!pkceSession || !pkceCallbackInput.trim()) return;
    setPkceBusy(true);
    try {
      const res = await ampOAuthExchange({
        session_id: pkceSession.sessionId,
        callback_url: pkceCallbackInput.trim(),
        proxy: proxyConfig,
      });
      form.setValue('credentials.apiKeys', [res.credentials], { shouldDirty: true, shouldValidate: true });
      if (form.getValues('credentials.apiKey')) {
        form.setValue('credentials.apiKey', undefined, { shouldDirty: true });
      }
      setPkceSession(null);
      setPkceCallbackInput('');
      toast.success(
        res.email
          ? t('channels.dialogs.amp.pkce.completedWithAccount', { account: res.email })
          : t('channels.dialogs.amp.pkce.completed')
      );
    } catch (err) {
      toast.error(err instanceof Error ? err.message : t('channels.dialogs.amp.errors.generic'));
    } finally {
      setPkceBusy(false);
    }
  };

  return (
    <div className='space-y-4'>
      <div className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
        <div className='pt-2 text-sm font-medium md:col-span-2 md:text-right'>
          {t('channels.dialogs.amp.pkce.title')}
        </div>
        <div className='space-y-2 rounded-lg border p-3 md:col-span-6'>
          <div className='flex flex-wrap items-center gap-2'>
            <Button
              type='button'
              size='sm'
              variant='secondary'
              disabled={pkceBusy}
              onClick={handlePKCEStart}
              data-testid='channel-amp-pkce-start'
            >
              {pkceSession ? t('channels.dialogs.amp.pkce.regenerate') : t('channels.dialogs.amp.pkce.start')}
            </Button>
            {pkceSession?.authUrl && (
              <>
                <Button
                  type='button'
                  size='sm'
                  variant='outline'
                  onClick={() => window.open(pkceSession.authUrl, '_blank', 'noopener,noreferrer')}
                >
                  <ExternalLink className='mr-1.5 h-3.5 w-3.5' />
                  {t('channels.dialogs.amp.pkce.openBrowser')}
                </Button>
                <Button
                  type='button'
                  size='sm'
                  variant='ghost'
                  onClick={async () => {
                    try {
                      await copyTextToClipboard(pkceSession.authUrl);
                      toast.success(t('channels.dialogs.amp.pkce.copied'));
                    } catch {
                      toast.error(t('channels.dialogs.amp.errors.generic'));
                    }
                  }}
                >
                  <Copy className='mr-1.5 h-3.5 w-3.5' />
                  {t('channels.dialogs.amp.pkce.copyUrl')}
                </Button>
              </>
            )}
          </div>

          <p className='text-muted-foreground text-xs'>{t('channels.dialogs.amp.pkce.description')}</p>

          {pkceSession && (
            <div className='space-y-2 pt-1'>
              <Input
                type='text'
                readOnly
                value={pkceSession.authUrl}
                className='font-mono text-xs'
                data-testid='channel-amp-pkce-url'
              />
              <div className='flex flex-col gap-2 sm:flex-row'>
                <Input
                  type='text'
                  value={pkceCallbackInput}
                  onChange={(e) => setPkceCallbackInput(e.target.value)}
                  placeholder={t('channels.dialogs.amp.pkce.pastePlaceholder')}
                  autoComplete='off'
                  spellCheck={false}
                  className='font-mono text-xs'
                  data-testid='channel-amp-pkce-callback-input'
                />
                <Button
                  type='button'
                  size='sm'
                  disabled={pkceBusy || !pkceCallbackInput.trim()}
                  onClick={handlePKCEExchange}
                  data-testid='channel-amp-pkce-exchange'
                >
                  {t('channels.dialogs.amp.pkce.finish')}
                </Button>
              </div>
            </div>
          )}
        </div>
      </div>

      <FormField
        control={form.control}
        name='settings.amp.hostname'
        render={({ field }) => (
          <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
              {t('channels.dialogs.fields.amp.hostname.label')}
            </FormLabel>
            <div className='space-y-1 md:col-span-6'>
              <FormControl>
                <Input
                  type='text'
                  value={field.value ?? ''}
                  onChange={field.onChange}
                  placeholder='Halley-MacbookPro'
                  autoComplete='off'
                  spellCheck={false}
                  data-testid='channel-amp-hostname-input'
                />
              </FormControl>
              <FormDescription className='text-xs'>
                {t('channels.dialogs.fields.amp.hostname.description')}
              </FormDescription>
              <FormMessage />
            </div>
          </FormItem>
        )}
      />

      <FormField
        control={form.control}
        name='settings.amp.workspaceBase'
        render={({ field }) => (
          <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
              {t('channels.dialogs.fields.amp.workspaceBase.label')}
            </FormLabel>
            <div className='space-y-1 md:col-span-6'>
              <FormControl>
                <Input
                  type='text'
                  value={field.value ?? ''}
                  onChange={field.onChange}
                  placeholder='/User/Runner/WorkSpace'
                  autoComplete='off'
                  spellCheck={false}
                  data-testid='channel-amp-workspace-base-input'
                />
              </FormControl>
              <FormDescription className='text-xs'>
                {t('channels.dialogs.fields.amp.workspaceBase.description')}
              </FormDescription>
              <FormMessage />
            </div>
          </FormItem>
        )}
      />

      <FormField
        control={form.control}
        name='settings.amp.clientVersion'
        render={({ field }) => (
          <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
              {t('channels.dialogs.fields.amp.clientVersion.label')}
            </FormLabel>
            <div className='space-y-1 md:col-span-6'>
              <FormControl>
                <Input
                  type='text'
                  value={field.value ?? ''}
                  onChange={field.onChange}
                  placeholder='0.0.1798171249-g3ab116'
                  autoComplete='off'
                  spellCheck={false}
                  data-testid='channel-amp-client-version-input'
                />
              </FormControl>
              <FormDescription className='text-xs'>
                {t('channels.dialogs.fields.amp.clientVersion.description')}
              </FormDescription>
              <FormMessage />
            </div>
          </FormItem>
        )}
      />

      <FormField
        control={form.control}
        name='settings.amp.includeCostInfo'
        render={({ field }) => (
          <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
              {t('channels.dialogs.fields.amp.includeCostInfo.label')}
            </FormLabel>
            <div className='space-y-1 pt-1.5 md:col-span-6'>
              <FormControl>
                <Switch
                  checked={field.value ?? true}
                  onCheckedChange={field.onChange}
                  data-testid='channel-amp-include-cost-switch'
                />
              </FormControl>
              <FormDescription className='text-xs'>
                {t('channels.dialogs.fields.amp.includeCostInfo.description')}
              </FormDescription>
            </div>
          </FormItem>
        )}
      />

      <FormField
        control={form.control}
        name='settings.amp.includeContextAnalysis'
        render={({ field }) => (
          <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
              {t('channels.dialogs.fields.amp.includeContextAnalysis.label')}
            </FormLabel>
            <div className='space-y-1 pt-1.5 md:col-span-6'>
              <FormControl>
                <Switch
                  checked={field.value ?? false}
                  onCheckedChange={field.onChange}
                  data-testid='channel-amp-include-context-switch'
                />
              </FormControl>
              <FormDescription className='text-xs'>
                {t('channels.dialogs.fields.amp.includeContextAnalysis.description')}
              </FormDescription>
            </div>
          </FormItem>
        )}
      />

      <FormField
        control={form.control}
        name='settings.amp.preventPaidCreditFallback'
        render={({ field }) => (
          <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
              {t('channels.dialogs.fields.amp.preventPaidCreditFallback.label')}
            </FormLabel>
            <div className='space-y-1 pt-1.5 md:col-span-6'>
              <FormControl>
                <Switch
                  checked={field.value ?? false}
                  onCheckedChange={field.onChange}
                  data-testid='channel-amp-prevent-fallback-switch'
                />
              </FormControl>
              <FormDescription className='text-xs'>
                {t('channels.dialogs.fields.amp.preventPaidCreditFallback.description')}
              </FormDescription>
            </div>
          </FormItem>
        )}
      />

      {preventPaidCreditFallback && (
        <FormField
          control={form.control}
          name='settings.amp.fallbackCooldownMinutes'
          render={({ field }) => (
            <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
              <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
                {t('channels.dialogs.fields.amp.fallbackCooldownMinutes.label')}
              </FormLabel>
              <div className='space-y-1 md:col-span-6'>
                <FormControl>
                  <Input
                    type='number'
                    min={1}
                    max={1440}
                    value={field.value ?? 20}
                    onChange={(e) => {
                      const parsed = Number.parseInt(e.target.value, 10);
                      field.onChange(Number.isFinite(parsed) ? parsed : undefined);
                    }}
                    placeholder='20'
                    data-testid='channel-amp-fallback-cooldown-input'
                  />
                </FormControl>
                <FormDescription className='text-xs'>
                  {t('channels.dialogs.fields.amp.fallbackCooldownMinutes.description')}
                </FormDescription>
                <FormMessage />
              </div>
            </FormItem>
          )}
        />
      )}
    </div>
  );
}
