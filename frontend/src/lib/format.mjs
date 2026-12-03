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

// Tự ghép dd/MM/yyyy HH:mm: kiểu "short" của vi-VN đặt giờ trước ngày và năm 2 chữ số ("00:43 23/8/21"), khó đọc.
const dateParts = new Intl.DateTimeFormat('en-GB', {
  timeZone: 'Asia/Ho_Chi_Minh',
  day: '2-digit',
  month: '2-digit',
  year: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});
const partsOf = (value) => Object.fromEntries(dateParts.formatToParts(new Date(value)).map((p) => [p.type, p.value]));

/** Thời điểm theo giờ Việt Nam: "23/08/2021 00:43". */
export const date = (value) => {
  if (!value) return 'Chưa có số liệu tổng hợp';
  const p = partsOf(value);
  return `${p.day}/${p.month}/${p.year} ${p.hour}:${p.minute}`;
};

/** Chỉ ngày, theo giờ Việt Nam: "23/08/2021". */
export const day = (value) => {
  if (!value) return '—';
  const p = partsOf(value);
  return `${p.day}/${p.month}/${p.year}`;
};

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

export const priorityLabel = (value) =>
  ({ urgent: 'Kiểm tra gấp', act: 'Cần xử lý', watch: 'Theo dõi', insufficient: 'Chưa đủ mẫu' })[value] || value;

export const alertAction = (value) => value.replace(/^\[[^\]]+\]\s*/u, '');

export const windowLabel = (value) => ({ week: 'Theo tuần', '28d': '28 ngày' })[value] || value;
