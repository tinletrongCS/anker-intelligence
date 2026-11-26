import { test } from 'node:test';
import { strict as assert } from 'node:assert';
import { alertStatus, date, day, number, percent, rate, sentiment, shortDate, status } from '../src/lib/format.mjs';

test('missing rates stay missing and include the sample', () => {
  assert.equal(rate(null, 0), '— · N=0');
  assert.match(rate(0.3, 60), /30,0\s?% · N=60/);
});

test('pending is not neutral', () => {
  assert.equal(status('pending'), 'Đang chờ phân tích');
  assert.notEqual(status('pending'), sentiment('neutral'));
});

test('numbers and percents use Vietnamese format', () => {
  assert.equal(number(12345), '12.345');
  assert.equal(number(null), '—');
  assert.match(percent(0.8421052631578947), /84,2\s?%/);
});

test('window dates are shown as day/month without timezone shifts', () => {
  assert.equal(shortDate('2026-11-16'), '16/11');
});

test('timestamps read day first in Vietnam time, with a 4-digit year', () => {
  // 17:43 UTC ngày 22 = 00:43 ngày 23 theo giờ Việt Nam
  assert.equal(date('2021-08-22T17:43:00Z'), '23/08/2021 00:43');
  assert.equal(day('2021-08-22T17:43:00Z'), '23/08/2021');
  assert.equal(day(null), '—');
  assert.equal(date(null), 'Chưa có số liệu tổng hợp');
});

test('small samples are never labelled as an alert', () => {
  assert.equal(alertStatus('insufficient_sample'), 'Chưa đủ mẫu');
});
