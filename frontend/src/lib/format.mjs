// Hàm định dạng hiển thị. Chỉ định dạng số liệu API trả về, KHÔNG tính lại KPI.

const numberFormat = new Intl.NumberFormat('vi-VN');
const percentFormats = new Map();

export const number = (value) => (value == null ? '—' : numberFormat.format(value));

export const percent = (value, digits = 1) => {
  if (value == null) return '—';
  if (!percentFormats.has(digits)) {
    percentFormats.set(
      digits,
      new Intl.NumberFormat('vi-VN', { style: 'percent', minimumFractionDigits: digits, maximumFractionDigits: digits }),
    );
  }
  return percentFormats.get(digits).format(value);
};

/** Tỷ lệ luôn đi kèm số mẫu N; tỷ lệ null hiển thị "—". */
export const rate = (value, n) => `${percent(value)} · N=${n ?? '—'}`;

const dateTimeFormat = new Intl.DateTimeFormat('vi-VN', {
  timeZone: 'Asia/Ho_Chi_Minh',
  dateStyle: 'short',
  timeStyle: 'short',
});

export const date = (value) => (value ? dateTimeFormat.format(new Date(value)) : 'Chưa có số liệu tổng hợp');

/** "2026-11-16" → "16/11" (ngày của cửa sổ thời gian, không đổi múi giờ). */
export const shortDate = (value) => {
  if (!value) return '—';
  const [, month, day] = value.split('-');
  return `${day}/${month}`;
};

export const status = (value) =>
  ({
    ok: 'Đã phân tích',
    pending: 'Đang chờ phân tích',
    invalid_output: 'AI trả sai định dạng',
    model_error: 'Lỗi model, sẽ thử lại',
    not_applicable: 'Không có nội dung',
  })[value] || value;

export const sentiment = (value) =>
  ({ positive: 'Khen', negative: 'Chê', neutral: 'Trung lập', mixed: 'Vừa khen vừa chê' })[value] || value;

export const alertStatus = (value) =>
  ({ emerging: 'Tăng đáng chú ý', watch: 'Theo dõi', insufficient_sample: 'Chưa đủ mẫu' })[value] || value;

export const windowLabel = (value) => ({ week: 'Theo tuần', '28d': '28 ngày' })[value] || value;
