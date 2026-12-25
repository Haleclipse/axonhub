// 职责: 提供 Amp 渠道与供应商使用的 SVG 图标。
// 关联文件:
//   frontend/src/features/channels/data/config_channels.ts
//   frontend/src/features/channels/data/config_providers.ts
// 遵循的 Rules:
//   .agents/rules/frontend-ui.md
import React from 'react';

interface AmpIconProps {
  size?: number | string;
  className?: string;
  style?: React.CSSProperties;
}

export const AmpIcon: React.FC<AmpIconProps> = ({
  size = 20,
  className = '',
  style = {},
  ...rest
}) => {
  return (
    <svg
      height={size}
      style={{ flex: '0 0 auto', lineHeight: 1, ...style }}
      viewBox='0 0 64 64'
      width={size}
      xmlns='http://www.w3.org/2000/svg'
      className={className}
      {...rest}
    >
      <title>Amp</title>
      <rect width='64' height='64' rx='16' fill='#18181B' />
      <path
        d='M35.5 13L18 35H30.5L27.5 51L46 28.5H33.5L35.5 13Z'
        fill='#F97316'
      />
    </svg>
  );
};

export default AmpIcon;
