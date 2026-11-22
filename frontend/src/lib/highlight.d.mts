export type Segment = { text: string; highlight: boolean; sentiment?: string };
export function highlightEvidence(
  text: string | null,
  evidences: { text: string | null; grounded: boolean; sentiment?: string }[],
): Segment[];
