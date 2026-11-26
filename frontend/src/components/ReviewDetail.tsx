import { Link } from 'react-router-dom';

import type { ReviewDetail } from '../api/types';
import { useApi } from '../api/useApi';
import { date, sentiment } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { CategoryTag, EvidenceText, Stars, StatusBadge } from './Badges';
import { DataTable } from './DataTable';
import { Icon } from './Icon';
import { Modal } from './Modal';
import { ErrorState, LoadingState } from './States';
import { Truncate } from './Truncate';

/** Các trường của một đánh giá, bố cục "object detail" của Metabase: tên trường bên trái, giá trị bên phải. */
export function ReviewFields({ review: r }: { review: ReviewDetail }) {
  const labels = useLabels();
  return (
    <dl className="object-fields">
      <div className="object-row">
        <dt>Sản phẩm</dt>
        <dd>
          <Link className="cell-link" to={`/products/${encodeURIComponent(r.product_uid)}`}>
            <Truncate lines={2}>{r.product_name}</Truncate>
          </Link>
        </dd>
      </div>
      <div className="object-row">
        <dt>Mã sản phẩm</dt>
        <dd className="code">{r.product_uid}</dd>
      </div>
      <div className="object-row">
        <dt>Nhóm</dt>
        <dd>
          <CategoryTag id={r.category_id} />
        </dd>
      </div>
      <div className="object-row">
        <dt>Số sao</dt>
        <dd>
          <Stars value={r.rating} />
        </dd>
      </div>
      <div className="object-row">
        <dt>Nội dung</dt>
        <dd>
          <p className="quote">
            <EvidenceText text={r.text} predictions={r.predictions} />
          </p>
        </dd>
      </div>
      <div className="object-row">
        <dt>Ngày khách đăng</dt>
        <dd>{r.review_created_at ? date(r.review_created_at) : '—'}</dd>
      </div>
      <div className="object-row">
        <dt>Thu thập lúc</dt>
        <dd>{date(r.fetched_at)}</dd>
      </div>
      <div className="object-row">
        <dt>Trạng thái AI</dt>
        <dd>
          <StatusBadge value={r.absa_status} />
        </dd>
      </div>
      <div className="object-row">
        <dt>AI phân tích lúc</dt>
        <dd>{r.predicted_at ? date(r.predicted_at) : <span className="muted">Chưa phân tích</span>}</dd>
      </div>
      {r.absa_error && (
        <div className="object-row">
          <dt>Lỗi AI</dt>
          <dd className="error-text">{r.absa_error}</dd>
        </div>
      )}
      <div className="object-row">
        <dt>Nhãn AI</dt>
        <dd>
          {r.absa_status !== 'ok' ? (
            <span className="muted">Chưa có nhãn AI. Đánh giá này không được tính là trung lập.</span>
          ) : r.predictions.length === 0 ? (
            <span className="muted">Không nhắc tới khía cạnh nào.</span>
          ) : (
            <DataTable
              rows={r.predictions}
              rowKey={(p) => p.aspect_id}
              footer={`${r.predictions.length} khía cạnh`}
              columns={[
                { key: 'a', header: 'Khía cạnh', sortValue: (p) => labels.aspect(p.aspect_id), render: (p) => labels.aspect(p.aspect_id) },
                {
                  key: 's',
                  header: 'Cảm xúc',
                  sortValue: (p) => sentiment(p.sentiment),
                  render: (p) => <span className={`badge ${p.sentiment}`}>{sentiment(p.sentiment)}</span>,
                },
                { key: 'e', header: 'Bằng chứng', render: (p) => p.evidence_text ?? '—' },
                {
                  key: 'g',
                  header: 'Có trong đánh giá',
                  sortValue: (p) => (p.evidence_grounded ? 0 : 1),
                  render: (p) => (p.evidence_grounded ? 'Có' : <span className="muted">Không</span>),
                },
              ]}
            />
          )}
        </dd>
      </div>
    </dl>
  );
}

/**
 * Xem nhanh một đánh giá trong modal, không rời danh sách. `siblings` là mã các đánh giá đang hiện trong bảng
 * để chuyển trước/sau (nút hoặc phím ← →).
 */
export function ReviewModal({
  reviewUid,
  siblings = [],
  onNavigate,
  onClose,
}: {
  reviewUid: string;
  siblings?: string[];
  onNavigate?: (reviewUid: string) => void;
  onClose: () => void;
}) {
  const review = useApi<ReviewDetail>(`/reviews/${encodeURIComponent(reviewUid)}`);
  const index = siblings.indexOf(reviewUid);
  const previous = index > 0 ? siblings[index - 1] : null;
  const next = index >= 0 && index < siblings.length - 1 ? siblings[index + 1] : null;
  const r = review.data?.review_uid === reviewUid ? review.data : null;

  return (
    <Modal
      wide
      flush
      icon="comment"
      title={`Đánh giá ${reviewUid}`}
      subtitle={r && <StatusBadge value={r.absa_status} />}
      onClose={onClose}
      onKeyDown={(event) => {
        if (!onNavigate || event.target instanceof HTMLInputElement) return;
        if (event.key === 'ArrowLeft' && previous) onNavigate(previous);
        if (event.key === 'ArrowRight' && next) onNavigate(next);
      }}
      headerActions={
        <Link
          className="icon-btn"
          to={`/reviews/${encodeURIComponent(reviewUid)}`}
          aria-label="Mở trang riêng của đánh giá"
          title="Mở trang riêng"
        >
          <Icon name="external" />
        </Link>
      }
      footer={
        onNavigate && index >= 0 ? (
          <>
            <span className="modal-footer-group">
              Đánh giá {index + 1}/{siblings.length} trên trang này · dùng phím ← →
            </span>
            <span className="modal-footer-group">
              <button type="button" className="btn" disabled={!previous} onClick={() => previous && onNavigate(previous)}>
                <Icon name="chevronLeft" /> Trước
              </button>
              <button type="button" className="btn" disabled={!next} onClick={() => next && onNavigate(next)}>
                Sau <Icon name="chevronRight" />
              </button>
            </span>
          </>
        ) : undefined
      }
    >
      {review.error ? (
        <ErrorState error={review.error} onRetry={review.reload} />
      ) : !r ? (
        <LoadingState />
      ) : (
        <ReviewFields review={r} />
      )}
    </Modal>
  );
}
