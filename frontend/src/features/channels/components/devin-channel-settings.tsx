// 职责: 在渠道编辑弹窗中渲染 Devin 专属设置（回落模式、冷却时间、CLI 版本号）。
// 关联文件:
//   frontend/src/features/channels/components/channels-action-dialog.tsx
//   frontend/src/features/channels/data/schema.ts
//   frontend/src/locales/en/channels.json
//   frontend/src/locales/zh-CN/channels.json
// 遵循的 Rules:
//   .agents/rules/frontend-general.md
//   .agents/rules/frontend-i18n.md
//   .agents/rules/frontend-ui.md
import type { UseFormReturn } from 'react-hook-form';
import { useTranslation } from 'react-i18next';
import { FormControl, FormDescription, FormField, FormItem, FormLabel, FormMessage } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select';
import type { ProxyConfig } from '../hooks/use-oauth-flow';
import { DevinAuthPanel } from './devin-auth-panel';

interface DevinChannelSettingsProps {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  form: UseFormReturn<any>;
  channelId?: string;
  proxyConfig?: ProxyConfig;
}

export function DevinChannelSettings({ form, channelId, proxyConfig }: DevinChannelSettingsProps) {
  const { t } = useTranslation();

  return (
    <div className='space-y-4'>
      <FormField
        control={form.control}
        name='settings.devin.fallbackMode'
        render={({ field }) => (
          <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
              {t('channels.dialogs.fields.devin.fallbackMode.label')}
            </FormLabel>
            <div className='space-y-1 md:col-span-6'>
              <Select value={field.value || 'strict'} onValueChange={field.onChange}>
                <FormControl>
                  <SelectTrigger data-testid='channel-devin-fallback-mode-select'>
                    <SelectValue />
                  </SelectTrigger>
                </FormControl>
                <SelectContent>
                  <SelectItem value='strict'>{t('channels.dialogs.fields.devin.fallbackMode.options.strict')}</SelectItem>
                  <SelectItem value='lenient'>{t('channels.dialogs.fields.devin.fallbackMode.options.lenient')}</SelectItem>
                </SelectContent>
              </Select>
              <FormDescription className='text-xs'>
                {t('channels.dialogs.fields.devin.fallbackMode.description')}
              </FormDescription>
              <FormMessage />
            </div>
          </FormItem>
        )}
      />

      <FormField
        control={form.control}
        name='settings.devin.fallbackCooldownMinutes'
        render={({ field }) => (
          <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
              {t('channels.dialogs.fields.devin.fallbackCooldownMinutes.label')}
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
                  data-testid='channel-devin-fallback-cooldown-input'
                />
              </FormControl>
              <FormDescription className='text-xs'>
                {t('channels.dialogs.fields.devin.fallbackCooldownMinutes.description')}
              </FormDescription>
              <FormMessage />
            </div>
          </FormItem>
        )}
      />

      <FormField
        control={form.control}
        name='settings.devin.clientVersion'
        render={({ field }) => (
          <FormItem className='grid grid-cols-1 items-start gap-x-6 gap-y-2 md:grid-cols-8'>
            <FormLabel className='pt-2 font-medium md:col-span-2 md:text-right'>
              {t('channels.dialogs.fields.devin.clientVersion.label')}
            </FormLabel>
            <div className='space-y-1 md:col-span-6'>
              <FormControl>
                <Input
                  type='text'
                  value={field.value ?? ''}
                  onChange={field.onChange}
                  placeholder='3000.17.16'
                  autoComplete='off'
                  spellCheck={false}
                  data-testid='channel-devin-client-version-input'
                />
              </FormControl>
              <FormDescription className='text-xs'>
                {t('channels.dialogs.fields.devin.clientVersion.description')}
              </FormDescription>
              <FormMessage />
            </div>
          </FormItem>
        )}
      />

      <DevinAuthPanel form={form} channelId={channelId} proxyConfig={proxyConfig} />
    </div>
  );
}
