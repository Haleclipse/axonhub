// 职责: 提供 Devin 渠道与供应商使用的 SVG 图标。
// 关联文件:
//   frontend/src/features/channels/data/config_channels.ts
//   frontend/src/features/channels/data/config_providers.ts
import React from 'react';

interface DevinIconProps {
  size?: number | string;
  className?: string;
  style?: React.CSSProperties;
}

export const DevinIcon: React.FC<DevinIconProps> = ({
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
      <title>Devin</title>
      <rect width='64' height='64' rx='16' fill='#0F172A' />
      <path
        d='M20 18H33C42.3888 18 50 24.268 50 32C50 39.732 42.3888 46 33 46H20V18ZM28 25V39H32.5C37.7467 39 42 35.866 42 32C42 28.134 37.7467 25 32.5 25H28Z'
        fill='#34D399'
      />
    </svg>
  );
};

export default DevinIcon;
