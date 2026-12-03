import { test } from 'node:test';
import { strict as assert } from 'node:assert';
import { notificationSnapshot } from '../src/lib/notifications.mjs';

const data = {
  priority_counts: { urgent: 1, act: 1, watch: 0, insufficient: 5 },
  items: [{
    alert_id: 1, category_id: 'cable', product_uid: 'p_1', aspect_id: 'safety_hazard',
    window_type: '28d', window_start: '2021-07-27', priority: 'urgent',
    negative_count: 3, support_n: 4, baseline: 0, reason: '[Kiểm tra gấp] Kiểm tra các review và báo QA.',
  }, {
    alert_id: 2, category_id: 'cable', product_uid: null, aspect_id: 'durability',
    window_type: '28d', window_start: '2021-07-27', priority: 'act',
    negative_count: 10, support_n: 25, baseline: 0.1, reason: '[Cần xử lý] Kiểm tra lô hàng.',
  }],
};

test('republishing the same alerts does not notify again', () => {
  const republished = { ...data, priority_counts: { ...data.priority_counts, insufficient: 100 },
    items: data.items.map((item) => ({ ...item, alert_id: item.alert_id + 500 })).reverse() };
  assert.equal(notificationSnapshot(data, 'ps_1'), notificationSnapshot(republished, 'ps_1'));
});

test('priority counts, evidence metrics, actions and model versions change notifications', () => {
  const original = notificationSnapshot(data, 'ps_1');
  assert.notEqual(original, notificationSnapshot({ ...data, priority_counts: { ...data.priority_counts, urgent: 2 } }, 'ps_1'));
  for (const change of [{ negative_count: 4 }, { support_n: 5 }, { baseline: 0.2 }, { reason: 'Đọc lại bằng chứng mới.' }, { priority: 'act' }]) {
    assert.notEqual(original, notificationSnapshot({ ...data, items: [{ ...data.items[0], ...change }, data.items[1]] }, 'ps_1'));
  }
  assert.notEqual(original, notificationSnapshot(data, 'ps_2'));
});
