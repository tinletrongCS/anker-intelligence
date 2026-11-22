/**
 * Cắt nội dung review thành các đoạn, đánh dấu đoạn là bằng chứng (evidence) của nhãn AI.
 * Chỉ tô sáng evidence đã được xác nhận có trong review (grounded) và tìm thấy chính xác.
 *
 * @param {string | null} text
 * @param {{ text: string | null, grounded: boolean, sentiment?: string }[]} evidences
 * @returns {{ text: string, highlight: boolean, sentiment?: string }[]}
 */
export function highlightEvidence(text, evidences) {
  if (!text) return [];
  const ranges = [];
  for (const evidence of evidences) {
    if (!evidence.grounded || !evidence.text) continue;
    const start = text.indexOf(evidence.text);
    if (start < 0) continue;
    const end = start + evidence.text.length;
    if (ranges.some(([s, e]) => start < e && end > s)) continue; // không chồng đoạn
    ranges.push([start, end, evidence.sentiment]);
  }
  ranges.sort((a, b) => a[0] - b[0]);

  const segments = [];
  let position = 0;
  for (const [start, end, sentiment] of ranges) {
    if (start > position) segments.push({ text: text.slice(position, start), highlight: false });
    segments.push({ text: text.slice(start, end), highlight: true, sentiment });
    position = end;
  }
  if (position < text.length) segments.push({ text: text.slice(position), highlight: false });
  return segments;
}
