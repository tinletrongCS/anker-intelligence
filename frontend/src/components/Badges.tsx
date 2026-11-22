import { Fragment } from 'react';

import type { Prediction } from '../api/types';
import { alertStatus, sentiment, status } from '../lib/format.mjs';
import { highlightEvidence } from '../lib/highlight.mjs';
import { useLabels } from '../lib/labels';

/** Trạng thái AI. pending hiển thị "Đang chờ phân tích", KHÔNG bao giờ là "Trung lập". */
export function StatusBadge({ value }: { value: string }) {
  return <span className={`badge ${value}`}>{status(value)}</span>;
}

export function AlertBadge({ value }: { value: string }) {
  return <span className={`badge ${value}`}>{alertStatus(value)}</span>;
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
