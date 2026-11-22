import { useEffect, type ReactNode } from 'react';

import type { Meta } from '../api/types';
import { Icon, type IconName } from './Icon';

export function usePageTitle(title: string) {
  useEffect(() => {
    document.title = `${title} · Anker Seller Intelligence`;
  }, [title]);
}

export function PageHeader({
  title,
  description,
  icon,
  actions,
}: {
  title: ReactNode;
  description?: ReactNode;
  icon?: IconName;
  actions?: ReactNode;
}) {
  return (
    <header className="page-header">
      {icon && (
        <div className="page-title-icon">
          <Icon name={icon} />
        </div>
      )}
      <div>
        <h1>{title}</h1>
        {description && <p>{description}</p>}
      </div>
      {actions && <div className="page-header-actions">{actions}</div>}
    </header>
  );
}

/** Banner nhắc đang xem dữ liệu minh họa (prediction set của seed). */
export function DemoBanner({ meta }: { meta: Meta | null | undefined }) {
  if (!meta?.prediction_set_id?.startsWith('ps_seed')) return null;
  return (
    <div className="banner" role="note">
      <Icon name="info" />
      Đang hiển thị dữ liệu minh họa, không phải dữ liệu thật. Không dùng số liệu này trong báo cáo.
    </div>
  );
}

export function Tabs<T extends string>({
  value,
  tabs,
  onChange,
}: {
  value: T;
  tabs: { value: T; label: string }[];
  onChange: (value: T) => void;
}) {
  return (
    <div className="tabs" role="tablist">
      {tabs.map((tab) => (
        <button
          key={tab.value}
          type="button"
          role="tab"
          aria-selected={tab.value === value}
          className={`tab ${tab.value === value ? 'active' : ''}`}
          onClick={() => onChange(tab.value)}
        >
          {tab.label}
        </button>
      ))}
    </div>
  );
}
