# Dashboard Anker Seller Intelligence

Dashboard React + TypeScript + ECharts, giao diện theo phong cách Metabase. Cấu trúc thư mục, danh sách trang và quy
tắc khi sửa giao diện: xem mục **5b. Phát triển frontend** trong README ở thư mục gốc.

Chạy tại máy: sao chép `.env.example` thành `.env`, đặt `VITE_API_BASE_URL` trỏ đến backend, rồi chạy `npm ci` và `npm run dev`.
Kiểm tra trước khi tạo PR: `npm test` và `npm run build`.

Triển khai trên Render bằng **Static Site** từ cùng repository:

1. Sau khi commit và push thư mục `frontend`, chọn **New → Static Site**, chọn repo và nhánh cần triển khai.
2. Đặt **Root Directory** là `frontend`, **Build Command** là `npm ci && npm run build` và **Publish Directory** là `dist`.
3. Thêm biến môi trường `VITE_API_BASE_URL` với giá trị `https://anker-intelligence-sa.onrender.com/api/v1`.
4. Trong backend trên Render, đặt `CORS_ORIGINS` thành JSON array chứa URL frontend, ví dụ `["https://ten-frontend.onrender.com"]`. Khởi động lại backend nếu cần.
5. Khi site đã tạo, copy **Deploy Hook** trong Settings và thêm vào GitHub repository secret `RENDER_FRONTEND_HOOK`. Cấu hình Auto-Deploy Off nếu dùng workflow GitHub để triển khai sau CI.
6. Trong mục Redirects/Rewrites của Static Site, thêm rewrite từ `/*` đến `/index.html` để các đường dẫn chi tiết hoạt động khi tải lại trang.

Backend phải triển khai thành công và kết nối được database. Nếu chưa có dữ liệu Gold, giao diện sẽ báo dữ liệu chưa sẵn sàng. Không đưa mật khẩu database hoặc Deploy Hook vào mã nguồn.
