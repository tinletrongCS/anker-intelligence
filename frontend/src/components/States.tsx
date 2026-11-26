import type { ApiError } from '../api/client';
import { Icon } from './Icon';

const ERROR_TEXT: Record<string, { title: string; body: string; retry: boolean }> = {
  GOLD_NOT_READY: {
    title: 'Chưa có số liệu tổng hợp',
    body: 'R2 cần chạy bước sync Gold (README mục 9). Số liệu hiện ra sau lần chạy đầu tiên.',
    retry: false,
  },
  REVIEW_NOT_FOUND: { title: 'Không tìm thấy đánh giá này', body: 'Mã đánh giá không tồn tại.', retry: false },
  PRODUCT_NOT_FOUND: { title: 'Không tìm thấy sản phẩm này', body: 'Mã sản phẩm không tồn tại.', retry: false },
  INVALID_PARAMETER: { title: 'Bộ lọc không hợp lệ', body: 'Hãy chọn lại hoặc xóa bộ lọc.', retry: false },
  INVALID_CURSOR: { title: 'Trang không hợp lệ', body: 'Hãy quay về trang đầu.', retry: false },
};

export function LoadingState() {
  return (
    <div className="state" role="status">
      <div className="spinner" />
      <span className="sr-only">Đang tải dữ liệu…</span>
    </div>
  );
}

export function ErrorState({ error, onRetry }: { error: ApiError; onRetry?: () => void }) {
  const text = ERROR_TEXT[error.code] ?? {
    title: 'Không tải được dữ liệu',
    body: 'Kiểm tra kết nối tới máy chủ rồi thử lại.',
    retry: true,
  };
  return (
    <div className="state" role="alert">
      <Icon name="warning" />
      <strong>{text.title}</strong>
      <p>{text.body}</p>
      {text.retry && onRetry && (
        <button type="button" className="btn" onClick={onRetry}>
          Thử lại
        </button>
      )}
    </div>
  );
}

export function EmptyState({ title = 'Không có kết quả', body }: { title?: string; body?: string }) {
  return (
    <div className="state">
      <Icon name="search" />
      <strong>{title}</strong>
      {body && <p>{body}</p>}
    </div>
  );
}
