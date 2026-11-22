export type Meta = { data_as_of: string | null; prediction_set_id: string | null };
export type Response<T> = { data: T; meta: Meta };
export type Page<T> = { items: T[]; next_cursor: string | null };
export type Prediction = { aspect_id: string; sentiment: string; evidence_text: string | null; evidence_grounded: boolean };
export type Review = { review_uid: string; product_uid: string; category_id: string; rating: number | null; text: string | null; review_created_at: string | null; absa_status: string; predictions: Prediction[] };
export type ReviewDetail = Review & { product_name: string; fetched_at: string; predicted_at: string | null; absa_error: string | null };
export type Product = { product_uid: string; product_name: string; category_id: string; review_count: number | null; text_review_count: number | null; predicted_coverage: number | null };
export type Aspect = { aspect_id: string; window_start: string; text_review_count: number; mention_count: number; negative_count: number; negative_rate: number | null; complaint_prevalence: number | null };
export type Matrix = { category_id: string; aspect_id: string; mention_count: number; negative_count: number; negative_rate: number | null };
export type Alert = { alert_id: number; category_id: string; product_uid: string | null; aspect_id: string; window_start: string; support_n: number; negative_count: number; negative_rate: number | null; status: string; reason: string };
export type Overview = { review_count: number; text_review_count: number; predicted_count: number; predicted_coverage: number | null; top_complaints: { aspect_id: string; negative_count: number; mention_count: number }[] };
export type Freshness = { data_as_of: string | null; pending_count: number };

export class ApiError extends Error { constructor(public code: string, message: string) { super(message); } }
export async function apiGet<T>(path: string, params: Record<string, string> = {}): Promise<Response<T>> {
  const base = (import.meta.env.VITE_API_BASE_URL || 'http://localhost:8000/api/v1').replace(/\/$/, '');
  const query = new URLSearchParams(Object.entries(params).filter(([, value]) => value !== ''));
  let response: globalThis.Response;
  try { response = await fetch(`${base}${path}${query.size ? `?${query}` : ''}`); }
  catch { throw new ApiError('NETWORK_ERROR', 'Không kết nối được máy chủ.'); }
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    throw new ApiError(body?.error?.code || `HTTP_${response.status}`, body?.error?.message || 'Không tải được dữ liệu.');
  }
  return response.json();
}
