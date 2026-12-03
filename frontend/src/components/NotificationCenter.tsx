import { useEffect, useId, useRef, useState } from 'react';
import { Link } from 'react-router-dom';

import type { AlertPageData, AlertPriority } from '../api/types';
import { useApi } from '../api/useApi';
import { alertAction, date, number, priorityLabel } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { notificationSnapshot } from '../lib/notifications.mjs';
import { PriorityBadge } from './Badges';
import { Icon } from './Icon';
import { ErrorState, LoadingState } from './States';

const PRIORITIES: AlertPriority[] = ['urgent', 'act', 'watch'];
const STORAGE_KEY = 'anker-notifications-last-shown';

export function NotificationCenter() {
  const labels = useLabels();
  const id = useId();
  const panel = useRef<HTMLDivElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const lastSnapshot = useRef<string | null>(null);
  const [toast, setToast] = useState<string | null>(null);
  const alerts = useApi<AlertPageData>('/alerts', { window: '28d', exclude_status: 'insufficient_sample', limit: 6 });
  const total = alerts.data ? PRIORITIES.reduce((sum, priority) => sum + alerts.data!.priority_counts[priority], 0) : 0;
  const highest = PRIORITIES.find((priority) => (alerts.data?.priority_counts[priority] ?? 0) > 0);
  const snapshot = alerts.data ? notificationSnapshot(alerts.data, alerts.meta?.prediction_set_id) : null;

  useEffect(() => {
    const timer = window.setInterval(() => {
      if (document.visibilityState === 'visible') alerts.reload();
    }, 60_000);
    return () => window.clearInterval(timer);
  }, [alerts.reload]);

  useEffect(() => {
    if (snapshot === null) return;
    let previous = lastSnapshot.current;
    try {
      previous ??= localStorage.getItem(STORAGE_KEY);
      localStorage.setItem(STORAGE_KEY, snapshot);
    } catch {
      // Vẫn nhớ trong phiên hiện tại nếu trình duyệt chặn lưu trữ.
    }
    lastSnapshot.current = snapshot;
    if (snapshot !== previous && total > 0 && !panel.current?.matches(':popover-open')) setToast(snapshot);
    if (total === 0) setToast(null);
  }, [snapshot, total]);

  useEffect(() => {
    if (!toast) return;
    const timer = window.setTimeout(() => setToast(null), 10_000);
    return () => window.clearTimeout(timer);
  }, [toast]);

  return (
    <>
      <button ref={trigger} type="button" className="notification-trigger" popoverTarget={id}
        aria-haspopup="dialog" aria-controls={id}
        aria-label={alerts.error ? 'Thông báo: không tải được dữ liệu' : alerts.data ? `Thông báo: ${number(total)} mục cần chú ý` : 'Thông báo: đang tải'}
        title="Thông báo">
        <Icon name="bell" />
        {total > 0 && <span className="notification-count" aria-hidden="true">{total > 99 ? '99+' : number(total)}</span>}
      </button>

      <div ref={panel} id={id} popover="auto" role="dialog" aria-labelledby={`${id}-title`}
        className="notification-panel"
        onToggle={(event) => { if (event.currentTarget.matches(':popover-open')) setToast(null); }}>
        <header className="notification-header">
          <div><h2 id={`${id}-title`}>Thông báo</h2><p>Việc cần chú ý trong kỳ 28 ngày</p></div>
          <button type="button" className="icon-btn" aria-label="Cập nhật thông báo" disabled={alerts.loading} onClick={alerts.reload}>
            <Icon name="refresh" />
          </button>
          <button type="button" className="icon-btn" aria-label="Đóng thông báo" onClick={() => panel.current?.hidePopover()}>
            <Icon name="close" />
          </button>
        </header>
        {alerts.error ? (
          <ErrorState error={alerts.error} onRetry={alerts.reload} />
        ) : !alerts.data ? (
          <LoadingState />
        ) : total === 0 ? (
          <div className="notification-empty"><Icon name="check" /><p>Chưa có việc cần chú ý trong bản Gold hiện tại.</p></div>
        ) : (
          <>
            <div className="notification-summary">
              {PRIORITIES.map((priority) => <div key={priority}><PriorityBadge value={priority} /><strong>{number(alerts.data!.priority_counts[priority])}</strong></div>)}
            </div>
            <ul className="notification-list">
              {alerts.data.items.map((item) => (
                <li key={item.alert_id}>
                  <Link className="notification-item" to={`/reviews?${new URLSearchParams({
                    category_id: item.category_id, aspect_id: item.aspect_id, sentiment: 'negative',
                    ...(item.product_uid ? { product_uid: item.product_uid } : {}),
                  })}`} onClick={() => panel.current?.hidePopover()}>
                    <div className="notification-item-heading"><PriorityBadge value={item.priority} /><span>{item.product_uid ? 'Sản phẩm' : 'Danh mục'}</span></div>
                    <strong title={item.product_name ?? labels.category(item.category_id)}>{item.product_name ?? labels.category(item.category_id)}</strong>
                    <span className="notification-aspect">{labels.aspect(item.aspect_id)} · {labels.category(item.category_id)}</span>
                    <p title={alertAction(item.reason)}>{alertAction(item.reason)}</p>
                  </Link>
                </li>
              ))}
            </ul>
          </>
        )}
        <footer className="notification-footer">
          <Link to="/alerts" onClick={() => panel.current?.hidePopover()}>Xem tất cả việc cần làm <Icon name="chevronRight" /></Link>
          {alerts.meta?.data_as_of && <small>Gold cập nhật đến {date(alerts.meta.data_as_of)}</small>}
        </footer>
      </div>

      {toast && alerts.data && highest && total > 0 && (
        <div className="notification-toast" role="status" aria-live="polite" data-priority={highest}>
          <div className="notification-toast-heading"><strong>{priorityLabel(highest)}</strong>
            <button type="button" className="icon-btn" aria-label="Ẩn thông báo" onClick={() => setToast(null)}><Icon name="close" /></button>
          </div>
          <p>Có {number(alerts.data.priority_counts[highest])} mục cần xem trong kỳ 28 ngày.</p>
          <button type="button" className="btn" onClick={() => trigger.current?.click()}>Xem thông báo <Icon name="chevronRight" /></button>
        </div>
      )}
    </>
  );
}
