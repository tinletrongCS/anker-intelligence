-- Snapshot of docs/taxonomy_v2.json. Legacy IDs stay valid for historical records.
INSERT INTO dim_category (category_id, display_name) VALUES
    ('wired_charger', 'Sạc có dây'),
    ('wireless_charger', 'Sạc không dây'),
    ('power_bank', 'Pin dự phòng'),
    ('cable', 'Cáp sạc'),
    ('phone_case', 'Ốp điện thoại')
ON CONFLICT (category_id) DO UPDATE SET display_name = excluded.display_name;

INSERT INTO dim_aspect (aspect_id, display_name, description, taxonomy_version) VALUES
    ('durability', 'Độ bền / lỗi hỏng', 'Malfunction or failure, either out of the box (dead on arrival, never worked, defective) or over time (stops working, breaks, frays, degrades); also lasting well.', 'taxonomy_v2'),
    ('build_quality', 'Chất lượng hoàn thiện', 'Materials, sturdiness and finish as received: feels solid, well made, cheap or flimsy. No time element; failures belong to durability.', 'taxonomy_v2'),
    ('compatibility', 'Tương thích', 'Works or not with specific devices, standards (Quick Charge, PD, MFi) or cases; ''accessory not supported''. Physical looseness belongs to connector_fit.', 'taxonomy_v2'),
    ('price_value', 'Giá / đáng tiền', 'Price and value for money: cheap, expensive, worth it, overpriced.', 'taxonomy_v2'),
    ('customer_support', 'Hỗ trợ / bảo hành', 'Warranty, replacement, refund, or contact with the seller or Anker support.', 'taxonomy_v2'),
    ('safety_hazard', 'An toàn', 'Fire, smoke, sparks, melting, burning smell, swollen battery, or damage to a connected device. Merely warm or hot belongs to thermal_behavior.', 'taxonomy_v2'),
    ('charging_speed', 'Tốc độ sạc', 'How fast it charges the connected device: fast, slow, wattage, Quick Charge or PD speed, ''takes forever''.', 'taxonomy_v2'),
    ('size_portability', 'Kích thước / gọn nhẹ', 'Size, weight, compactness, foldable plug, easy or hard to carry and travel with.', 'taxonomy_v2'),
    ('connector_fit', 'Độ khít đầu cắm', 'Physical fit of the plug or connector in an outlet, car socket or port: snug, loose, wobbly, falls out, must be held at an angle.', 'taxonomy_v2'),
    ('thermal_behavior', 'Nhiệt độ', 'Gets warm or hot, or stays cool, during use, without fire, smoke, melting or damage.', 'taxonomy_v2'),
    ('indicator_light', 'Đèn báo', 'LED or indicator light: too bright, blinking, confusing, misleading, or useful.', 'taxonomy_v2'),
    ('placement_alignment', 'Vị trí đặt máy', 'Phone must sit on an exact spot; slides off, stops charging when moved; stand angle or orientation.', 'taxonomy_v2'),
    ('noise', 'Tiếng ồn', 'Fan noise, coil whine, buzzing or other sounds from the charger.', 'taxonomy_v2'),
    ('battery_capacity', 'Dung lượng pin', 'Real capacity: how many full charges it gives, mAh versus claim, how long it holds charge while stored.', 'taxonomy_v2'),
    ('recharge_time', 'Thời gian nạp lại', 'Time or speed to recharge the power bank itself; input speed; pass-through charging.', 'taxonomy_v2'),
    ('cable_length', 'Độ dài cáp', 'Cable length: right length, too short, too long.', 'taxonomy_v2'),
    ('data_transfer', 'Truyền dữ liệu', 'Data sync, file transfer speed, OTG or adapter data function.', 'taxonomy_v2'),
    ('protection', 'Bảo vệ', 'Protection against drops, scratches and impact; raised edges around the screen or camera.', 'taxonomy_v2'),
    ('fit_cutouts', 'Độ vừa / lỗ khoét', 'How the case fits the phone; buttons, port and camera cutouts aligned, blocked or hard to press.', 'taxonomy_v2'),
    ('grip_feel', 'Độ bám tay', 'Grip, slipperiness, texture, feel in hand, fingerprints.', 'taxonomy_v2'),
    ('appearance', 'Ngoại hình', 'Look, color, clarity, design; yellowing or discoloration.', 'taxonomy_v2'),
    ('slimness', 'Độ mỏng', 'Thin or bulky; how much size the case adds to the phone.', 'taxonomy_v2')
ON CONFLICT (aspect_id) DO UPDATE SET
    display_name = excluded.display_name,
    description = excluded.description,
    taxonomy_version = excluded.taxonomy_version;

INSERT INTO aspect_applicability (category_id, aspect_id, applicable)
SELECT c.category_id, a.aspect_id,
       CASE c.category_id
           WHEN 'wired_charger' THEN a.aspect_id IN (
               'charging_speed', 'size_portability', 'connector_fit', 'thermal_behavior', 'indicator_light', 'durability', 'compatibility', 'price_value', 'customer_support', 'safety_hazard')
           WHEN 'wireless_charger' THEN a.aspect_id IN (
               'charging_speed', 'placement_alignment', 'noise', 'thermal_behavior', 'indicator_light', 'durability', 'compatibility', 'price_value', 'customer_support', 'safety_hazard')
           WHEN 'power_bank' THEN a.aspect_id IN (
               'battery_capacity', 'size_portability', 'charging_speed', 'recharge_time', 'thermal_behavior', 'durability', 'compatibility', 'price_value', 'customer_support', 'safety_hazard')
           WHEN 'cable' THEN a.aspect_id IN (
               'charging_speed', 'cable_length', 'connector_fit', 'data_transfer', 'durability', 'build_quality', 'compatibility', 'price_value', 'customer_support', 'safety_hazard')
           WHEN 'phone_case' THEN a.aspect_id IN (
               'protection', 'fit_cutouts', 'grip_feel', 'appearance', 'slimness', 'durability', 'build_quality', 'compatibility', 'price_value')
       END
FROM dim_category c CROSS JOIN dim_aspect a
WHERE c.category_id IN ('wired_charger', 'wireless_charger', 'power_bank', 'cable', 'phone_case')
  AND a.taxonomy_version = 'taxonomy_v2'
ON CONFLICT (category_id, aspect_id) DO UPDATE SET applicable = excluded.applicable;
