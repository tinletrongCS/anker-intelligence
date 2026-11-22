export const rate = (value, n) => `${value == null ? '—' : new Intl.NumberFormat('vi-VN', {style: 'percent', minimumFractionDigits: 1, maximumFractionDigits: 1}).format(value)} · N=${n ?? '—'}`;
export const date = value => value ? new Intl.DateTimeFormat('vi-VN', {timeZone:'Asia/Ho_Chi_Minh', dateStyle:'short', timeStyle:'short'}).format(new Date(value)) : 'Chưa có số liệu tổng hợp';
export const status = value => ({ok:'Đã phân tích', pending:'Đang chờ phân tích', invalid_output:'AI trả sai định dạng', model_error:'Lỗi model, sẽ thử lại', not_applicable:'Không có nội dung'})[value] || value;
