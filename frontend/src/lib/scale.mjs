/**
 * Màu nền cho định dạng có điều kiện (conditional formatting) của bảng, theo kiểu Metabase:
 * tỷ lệ càng cao màu đỏ càng đậm. null (chưa có dữ liệu) thì không tô.
 *
 * @param {number | null | undefined} value giá trị 0..1
 * @returns {string | null}
 */
export function heatColor(value) {
  if (value == null || Number.isNaN(value)) return null;
  const clamped = Math.min(1, Math.max(0, value));
  const alpha = 0.06 + clamped * 0.74;
  return `rgba(239, 140, 140, ${alpha.toFixed(2)})`;
}

/**
 * Màu cho tỷ lệ chê của một mục cảnh báo. Mục chưa đủ mẫu KHÔNG tô màu,
 * để không khiến người xem hiểu đó là cảnh báo (quy tắc trong Handoff).
 *
 * @param {number | null | undefined} value
 * @param {string} status emerging | watch | insufficient_sample
 * @returns {string | null}
 */
export function alertHeatColor(value, status) {
  return status === 'insufficient_sample' ? null : heatColor(value);
}

/**
 * Độ rộng (%) của thanh mini trong ô bảng, tỷ lệ với giá trị lớn nhất của cột.
 * @param {number | null | undefined} value
 * @param {number} max
 */
export function barWidth(value, max) {
  if (value == null || !max) return 0;
  return Math.round(Math.min(1, Math.max(0, value / max)) * 100);
}
