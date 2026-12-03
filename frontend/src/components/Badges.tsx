import { Fragment, type CSSProperties } from 'react';

import type { AlertPriority, Prediction } from '../api/types';
import { number, priorityLabel, sentiment, status } from '../lib/format.mjs';
import { highlightEvidence } from '../lib/highlight.mjs';
import { categoryColor, categoryIcon, useLabels } from '../lib/labels';
import { Icon } from './Icon';
import { Truncate } from './Truncate';

/** Tên nhóm sản phẩm kèm icon và màu riêng của nhóm (giống nhau ở mọi trang và biểu đồ). */
export function CategoryTag({ id }: { id: string | null | undefined }) {
  const labels = useLabels();
  if (!id) return <span className="muted">—</span>;
  return (
    <span className="category-tag" style={{ '--c': categoryColor(id) } as CSSProperties}>
      <Icon name={categoryIcon(id)} />
      {labels.category(id)}
    </span>
  );
}

/** Dạng gọn cho cột hẹp: chỉ icon của các nhóm; rê chuột hiện tên đầy đủ. */
export function CategoryIcons({ ids }: { ids: string[] }) {
  const labels = useLabels();
  if (ids.length === 0) return <span className="muted">—</span>;
  const names = ids.map((id) => labels.category(id));
  return (
    <Truncate tip={names.join('\n')} always className="category-icons" ariaLabel={names.join(', ')}>
      {ids.map((id) => (
        <span key={id} className="category-icon" style={{ '--c': categoryColor(id) } as CSSProperties}>
          <Icon name={categoryIcon(id)} />
        </span>
      ))}
    </Truncate>
  );
}

/**
 * Số lượng dạng huy hiệu: có dữ liệu thì xanh lá, bằng 0 thì xám kèm `emptyText`.
 * `tone="negative"` dùng cho lượt chê (đỏ).
 */
export function CountBadge({
  value,
  unit,
  emptyText,
  tone = 'count',
}: {
  value: number | null | undefined;
  unit: string;
  emptyText?: string;
  tone?: 'count' | 'negative' | 'pending';
}) {
  if (value == null) return <span className="muted">—</span>;
  if (value === 0) return <span className="badge">{emptyText ?? `0 ${unit}`}</span>;
  return (
    <span className={`badge ${tone}`}>
      {number(value)} {unit}
    </span>
  );
}

/** Trạng thái AI. pending hiển thị "Đang chờ phân tích", KHÔNG bao giờ là "Trung lập". */
export function StatusBadge({ value }: { value: string }) {
  return <span className={`badge ${value}`}>{status(value)}</span>;
}

export function PriorityBadge({ value }: { value: AlertPriority }) {
  return <span className={`badge priority-${value}`}>{priorityLabel(value)}</span>;
}

export function SentimentChips({ predictions }: { predictions: Prediction[] }) {
  const labels = useLabels();
  return (
    <span className="chips">
      {predictions.map((p) => (
        <span key={p.aspect_id} className={`badge ${p.sentiment}`}>
          {labels.aspect(p.aspect_id)} · {sentiment(p.sentiment)}
        </span>
      ))}
    </span>
  );
}

export function Stars({ value }: { value: number | null }) {
  if (value == null) return <span className="muted">—</span>;
  return (
    <span className="stars" aria-label={`${value} trên 5 sao`}>
      {'★'.repeat(value)}
      <span className="off">{'★'.repeat(5 - value)}</span>
    </span>
  );
}

/** Nội dung review với đoạn bằng chứng của nhãn AI được tô màu theo cảm xúc. */
export function EvidenceText({ text, predictions }: { text: string | null; predictions: Prediction[] }) {
  if (!text) return <span className="muted">Đánh giá không có nội dung.</span>;
  const segments = highlightEvidence(
    text,
    predictions.map((p) => ({ text: p.evidence_text, grounded: p.evidence_grounded, sentiment: p.sentiment })),
  );
  return (
    <>
      {segments.map((segment, index) =>
        segment.highlight ? (
          <mark key={index} className={`evidence ${segment.sentiment ?? ''}`}>
            {segment.text}
          </mark>
        ) : (
          <Fragment key={index}>{segment.text}</Fragment>
        ),
      )}
    </>
  );
}
