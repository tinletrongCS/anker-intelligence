import { test } from 'node:test';
import { strict as assert } from 'node:assert';
import { rate, status } from '../src/format.mjs';
test('missing rates stay missing and include the sample', () => { assert.equal(rate(null, 0), '— · N=0'); assert.match(rate(0.3, 60), /30,0\s?% · N=60/); });
test('pending is not neutral', () => { assert.equal(status('pending'), 'Đang chờ phân tích'); });
