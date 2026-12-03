// Kiểu dữ liệu bám theo OpenAPI của backend (/docs). Đổi field ở backend thì sửa ở đây.

export type Meta = { data_as_of: string | null; prediction_set_id: string | null; generated_at?: string };
export type ApiResponse<T> = { data: T; meta: Meta };
export type Page<T> = { items: T[]; next_cursor: string | null };

export type AbsaStatus = 'ok' | 'pending' | 'invalid_output' | 'model_error' | 'not_applicable';
export type Sentiment = 'positive' | 'negative' | 'neutral' | 'mixed';
export type AggWindow = 'week' | '28d';

export type TopComplaint = { aspect_id: string; negative_count: number; mention_count: number };

export type Overview = {
  category_id: string | null;
  review_count: number;
  text_review_count: number;
  predicted_count: number;
  pending_count: number;
  error_count: number;
  predicted_coverage: number | null;
  top_complaints: TopComplaint[];
};

export type ReviewTrendItem = {
  window_start: string;
  review_count: number;
  text_review_count: number;
  predicted_count: number;
  pending_count: number;
  error_count: number;
  predicted_coverage: number | null;
};
export type ReviewTrend = { window: AggWindow; category_id: string | null; items: ReviewTrendItem[] };

export type AspectTrendItem = {
  window_start: string;
  aspect_id: string;
  text_review_count: number;
  mention_count: number;
  negative_count: number;
  negative_rate: number | null;
  complaint_prevalence: number | null;
};
export type AspectTrend = { window: AggWindow; category_id: string | null; items: AspectTrendItem[] };

export type MatrixItem = {
  category_id: string;
  aspect_id: string;
  mention_count: number;
  negative_count: number;
  negative_rate: number | null;
};

export type Product = {
  product_uid: string;
  product_name: string;
  category_id: string;
  review_count: number | null;
  text_review_count: number | null;
  predicted_coverage: number | null;
};

export type ProductAspect = AspectTrendItem;
export type ProductAspects = {
  product_uid: string;
  product_name: string;
  category_id: string;
  window: AggWindow;
  items: ProductAspect[];
};

export type Prediction = {
  aspect_id: string;
  sentiment: Sentiment;
  evidence_text: string | null;
  evidence_grounded: boolean;
};

export type Review = {
  review_uid: string;
  product_uid: string;
  category_id: string;
  rating: number | null;
  text: string | null;
  review_created_at: string | null;
  absa_status: AbsaStatus;
  predictions: Prediction[];
};

export type ReviewDetail = Review & {
  product_name: string;
  fetched_at: string;
  predicted_at: string | null;
  absa_error: string | null;
};

export type AlertPriority = 'urgent' | 'act' | 'watch' | 'insufficient';

export type Alert = {
  alert_id: number;
  category_id: string;
  product_uid: string | null;
  product_name?: string | null;
  aspect_id: string;
  window_type: string;
  window_start: string;
  support_n: number;
  negative_count: number;
  negative_rate: number | null;
  baseline: number | null;
  status: 'emerging' | 'watch' | 'insufficient_sample';
  priority: AlertPriority;
  excess_negatives: number;
  reason: string;
};

export type AlertPageData = Page<Alert> & {
  total_count: number;
  status_counts: Record<Alert['status'], number>;
  priority_counts: Record<AlertPriority, number>;
};

export type Taxonomy = {
  categories: { category_id: string; display_name: string }[];
  aspects: { aspect_id: string; display_name: string; description: string | null }[];
  applicability: { category_id: string; aspect_ids: string[] }[];
};

export type Freshness = { last_ingested_at: string | null; data_as_of: string | null; pending_count: number };
