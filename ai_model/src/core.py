"""ABSA Core: analyze(ReviewInput) -> AbsaResult.

Độc lập với transport: không đọc Kafka, không truy cập PostgreSQL, không import vllm.
Worker (src/worker.py) chịu trách nhiệm nhận/gửi message và quyết định commit offset.

Ngữ nghĩa lỗi đối với worker:
- Trả AbsaResult (ok / invalid_output / model_error): publish lên absa.results.v1 rồi commit.
- Ném LLMTransientError (server sập, timeout, 429/5xx đã retry hết): KHÔNG publish, KHÔNG commit, thử lại sau.
  Lỗi serving không bao giờ bị ghi thành kết quả ABSA hàng loạt.
- Ném PredictionSetMismatchError (contract sai): đưa message vào DLQ, không phân tích.
"""
# src/core.py
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from .contracts import ERROR_MESSAGE_MAX_CHARS, AbsaResult, PredictionStatus, ReviewInput
from .llm_client import ChatBackend, LLMRequestError, LLMResponseError, LLMTransientError
from .preprocess import prepare_text, quote_safe_text, restore_evidence_quotes
from .prompt import build_messages, build_response_format
from .taxonomy import Taxonomy
from .validator import validate_model_output

__all__ = ["AbsaCore", "CoreConfig", "LLMTransientError", "PredictionSetMismatchError"]


class PredictionSetMismatchError(ValueError):
    """Request mang prediction_set_id khác version worker đang chạy."""


@dataclass(frozen=True)
class CoreConfig:
    """Giá trị lấy từ conf/runtime.toml (xem src/settings.py), không hardcode ở đây."""

    prediction_set_id: str  # version duy nhất worker dùng (model + prompt + taxonomy)
    max_chars: int
    max_tokens: int
    # finish_reason=length: thử lại ĐÚNG MỘT lần với giới hạn này.
    length_retry_max_tokens: int
    # JSON hỏng (malformed_json): gọi lại model tối đa N lần. Greedy về lý thuyết tất định, nhưng vLLM gộp nhiều
    # request vào một batch nên thỉnh thoảng output bị cắt giữa chuỗi; gọi lại ra JSON đúng (đo 2026-12-03: 2/692
    # review, chạy lại 3/3 hợp lệ). Lỗi khác (sai taxonomy, ...) lặp lại y hệt nên không retry.
    malformed_json_retries: int = 1


def _utc_now() -> datetime:
    return datetime.now(UTC)


class AbsaCore:
    def __init__(
        self, taxonomy: Taxonomy, backend: ChatBackend, config: CoreConfig, clock: Callable[[], datetime] = _utc_now
    ):
        self.taxonomy = taxonomy
        self.backend = backend
        self.config = config
        self._clock = clock

    def resolve_prediction_set_id(self, review: ReviewInput) -> str:
        """Một nguồn version duy nhất: cấu hình của worker. Request có version khác thì từ chối, không chọn ngầm."""
        requested = review.prediction_set_id
        if requested is not None and requested != self.config.prediction_set_id:
            raise PredictionSetMismatchError(
                f"request yêu cầu prediction_set_id={requested!r}, worker đang chạy {self.config.prediction_set_id!r}"
            )
        return self.config.prediction_set_id

    def analyze(self, review: ReviewInput) -> AbsaResult:
        """Gửi bản text an toàn dấu nháy trước; nếu ra invalid_output thì thử lại với text gốc (xem quote_safe_text)."""
        prediction_set_id = self.resolve_prediction_set_id(review)
        variants = [quote_safe_text(review.text)]
        if variants[0] != review.text:
            variants.append(review.text)
        for i, text in enumerate(variants):
            result = self._analyze_text(review, prediction_set_id, text)
            if result.status is not PredictionStatus.invalid_output or i == len(variants) - 1:
                return restore_evidence_quotes(result, sent=text, original=review.text)
        raise AssertionError("unreachable")

    def _analyze_text(self, review: ReviewInput, prediction_set_id: str, text: str) -> AbsaResult:
        prepared = prepare_text(text, self.config.max_chars)
        messages = build_messages(prepared, review.category_id, self.taxonomy)
        response_format = build_response_format(review.category_id, self.taxonomy)

        def result(status: PredictionStatus, predictions=(), error: str | None = None) -> AbsaResult:
            return AbsaResult(
                review_key=review.review_key,
                content_hash=review.content_hash,
                prediction_set_id=prediction_set_id,
                status=status,
                error_message=error[:ERROR_MESSAGE_MAX_CHARS] if error else None,
                predicted_at=self._clock(),
                predictions=list(predictions),
            )

        for attempt in range(self.config.malformed_json_retries + 1):
            try:
                completion = self.backend.complete(messages, response_format, self.config.max_tokens)
                if (
                    completion.finish_reason == "length"
                    and self.config.length_retry_max_tokens > self.config.max_tokens
                ):
                    completion = self.backend.complete(messages, response_format, self.config.length_retry_max_tokens)
            except LLMTransientError:
                raise
            except (LLMRequestError, LLMResponseError) as exc:
                return result(PredictionStatus.model_error, error=f"{exc.__class__.__name__}: {exc}")

            if completion.finish_reason == "length":
                return result(PredictionStatus.invalid_output, error="truncated_output: finish_reason=length")

            outcome = validate_model_output(
                completion.content, raw_text=text, category=review.category_id, taxonomy=self.taxonomy
            )
            retryable = (outcome.error_message or "").startswith("malformed_json")
            if not retryable or attempt == self.config.malformed_json_retries:
                return result(outcome.status, outcome.predictions, outcome.error_message)
        raise AssertionError("unreachable")
