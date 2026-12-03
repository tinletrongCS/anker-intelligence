/** Bỏ qua ID và thời điểm publish Gold để không thông báo lại cùng một kết quả. */
export function notificationSnapshot(data, predictionSetId) {
  // shortcut: Theo dõi tổng số và 6 mục đầu; dùng feed sự kiện khi cần lịch sử mọi cảnh báo riêng lẻ.
  const counts = ['urgent', 'act', 'watch'].map((priority) => data.priority_counts[priority]);
  const items = data.items.map((item) => JSON.stringify([
    item.category_id, item.product_uid, item.aspect_id, item.window_type, item.window_start,
    item.priority, item.negative_count, item.support_n, item.baseline, item.reason,
  ])).sort();
  return JSON.stringify([predictionSetId, counts, items]);
}
