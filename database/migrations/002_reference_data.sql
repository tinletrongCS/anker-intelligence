-- 002_reference_data.sql — Dữ liệu tham chiếu cố định của dự án: 4 nhóm sản phẩm.
-- Aspect/taxonomy KHÔNG nạp ở đây: R3 nạp từ taxonomy_v1.json (việc M02).
INSERT INTO dim_category (category_id, display_name) VALUES
    ('charger',    'Củ sạc'),
    ('cable',      'Cáp sạc'),
    ('power_bank', 'Pin dự phòng'),
    ('earphones',  'Tai nghe')
ON CONFLICT (category_id) DO NOTHING;
