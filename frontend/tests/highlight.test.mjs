import { test } from 'node:test';
import { strict as assert } from 'node:assert';
import { highlightEvidence } from '../src/lib/highlight.mjs';
import { barWidth, heatColor } from '../src/lib/scale.mjs';

const text = 'Sạc nhanh nhưng nóng kinh khủng.';

test('only grounded evidence is highlighted', () => {
  const segments = highlightEvidence(text, [
    { text: 'nóng kinh khủng', grounded: true, sentiment: 'negative' },
    { text: 'Sạc nhanh', grounded: false, sentiment: 'positive' },
  ]);
  assert.deepEqual(
    segments.filter((s) => s.highlight).map((s) => s.text),
    ['nóng kinh khủng'],
  );
  assert.equal(segments.map((s) => s.text).join(''), text);
});

test('several evidences keep their order and never overlap', () => {
  const segments = highlightEvidence(text, [
    { text: 'nóng', grounded: true },
    { text: 'Sạc nhanh', grounded: true },
    { text: 'nóng kinh', grounded: true },
  ]);
  assert.deepEqual(
    segments.filter((s) => s.highlight).map((s) => s.text),
    ['Sạc nhanh', 'nóng'],
  );
});

test('evidence missing from the text is ignored', () => {
  assert.deepEqual(highlightEvidence('Ổn', [{ text: 'nóng', grounded: true }]), [{ text: 'Ổn', highlight: false }]);
  assert.deepEqual(highlightEvidence(null, []), []);
});

test('heat colour is empty for missing rates and darker for higher rates', () => {
  assert.equal(heatColor(null), null);
  const alpha = (value) => Number(heatColor(value).match(/, ([\d.]+)\)$/)[1]);
  assert.ok(alpha(1) > alpha(0.3));
  assert.equal(barWidth(5, 10), 50);
  assert.equal(barWidth(null, 10), 0);
});

test('alerts with too few samples are never coloured as a warning', async () => {
  const { alertHeatColor } = await import('../src/lib/scale.mjs');
  assert.equal(alertHeatColor(1, 'insufficient_sample'), null);
  assert.notEqual(alertHeatColor(1, 'emerging'), null);
});
