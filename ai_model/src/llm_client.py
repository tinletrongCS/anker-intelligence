"""Client cho endpoint OpenAI-compatible /v1/chat/completions (vLLM serve). Không import vllm.

Phân loại lỗi:
- LLMTransientError: timeout, lỗi kết nối, HTTP 408/429/500/502/503/504. Retry có giới hạn với backoff;
  hết lượt thì ném lỗi cho bên gọi (worker giữ nguyên message, không commit offset, không ghi model_error).
- LLMRequestError: HTTP 4xx còn lại (vd. 400 prompt quá dài). Không retry: gửi lại sẽ cho cùng kết quả.
- LLMResponseError: HTTP 200 nhưng body không đúng dạng chat completion. Không retry.

Request luôn tắt thinking (chat_template_kwargs.enable_thinking=false), temperature 0 và dùng
response_format json_schema (API hiện hành của vLLM; không dùng guided_json đã bị bỏ từ v0.12).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

import httpx

RETRYABLE_STATUS = frozenset({408, 429, 500, 502, 503, 504})


class LLMError(Exception):
    """Lỗi khi gọi model server."""


class LLMTransientError(LLMError):
    """Lỗi tạm thời của serving; có thể thử lại sau."""


class LLMRequestError(LLMError):
    """Server từ chối request (4xx không retry được)."""

    def __init__(self, status_code: int, message: str):
        super().__init__(f"HTTP {status_code}: {message}")
        self.status_code = status_code


class LLMResponseError(LLMError):
    """Server trả 200 nhưng nội dung không dùng được."""


@dataclass(frozen=True)
class LLMConfig:
    """Giá trị lấy từ conf/runtime.toml (xem src/settings.py), không hardcode ở đây."""

    base_url: str  # không có /v1
    model: str  # = --served-model-name của vllm serve
    timeout_s: float
    temperature: float
    max_attempts: int  # tổng số lần gọi cho lỗi tạm thời
    backoff_s: float
    backoff_max_s: float
    api_key: str | None = None


@dataclass(frozen=True)
class Completion:
    content: str
    finish_reason: str | None
    model: str | None
    prompt_tokens: int | None
    completion_tokens: int | None
    latency_s: float
    attempts: int


class ChatBackend(Protocol):
    def complete(
        self, messages: list[dict[str, str]], response_format: dict[str, Any], max_tokens: int
    ) -> Completion: ...


def _error_text(response: httpx.Response) -> str:
    try:
        body = response.json()
        if isinstance(body, dict):
            error = body.get("error")
            if isinstance(error, dict) and error.get("message"):
                return str(error["message"])[:300]
            if body.get("message"):
                return str(body["message"])[:300]
    except ValueError:
        pass
    return response.text[:300] or response.reason_phrase


def _retry_after(response: httpx.Response) -> float | None:
    value = response.headers.get("retry-after")
    try:
        return float(value) if value is not None else None
    except ValueError:
        return None


class ChatClient:
    def __init__(
        self,
        config: LLMConfig,
        http_client: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.perf_counter,
    ):
        self.config = config
        headers = {"Authorization": f"Bearer {config.api_key}"} if config.api_key else {}
        self._http = http_client or httpx.Client(base_url=config.base_url, timeout=config.timeout_s, headers=headers)
        self._sleep = sleep
        self._clock = clock

    def close(self) -> None:
        self._http.close()

    def build_payload(
        self, messages: list[dict[str, str]], response_format: dict[str, Any], max_tokens: int
    ) -> dict[str, Any]:
        return {
            "model": self.config.model,
            "messages": messages,
            "temperature": self.config.temperature,
            "max_tokens": max_tokens,
            "response_format": response_format,
            "chat_template_kwargs": {"enable_thinking": False},
        }

    def health(self) -> bool:
        """GET /health của vLLM. Dùng cho circuit breaker ở worker."""
        try:
            return self._http.get("/health", timeout=5.0).status_code == 200
        except httpx.HTTPError:
            return False

    def complete(self, messages: list[dict[str, str]], response_format: dict[str, Any], max_tokens: int) -> Completion:
        payload = self.build_payload(messages, response_format, max_tokens)
        last_error: LLMTransientError | None = None
        for attempt in range(1, self.config.max_attempts + 1):
            started = self._clock()
            wait: float | None = None
            try:
                response = self._http.post("/v1/chat/completions", json=payload)
            except httpx.TimeoutException as exc:
                last_error = LLMTransientError(f"timeout: {exc.__class__.__name__}")
            except httpx.TransportError as exc:
                last_error = LLMTransientError(f"connection error: {exc.__class__.__name__}: {exc}")
            else:
                if response.status_code == 200:
                    return self._parse(response, self._clock() - started, attempt)
                if response.status_code in RETRYABLE_STATUS:
                    last_error = LLMTransientError(f"HTTP {response.status_code}: {_error_text(response)}")
                    wait = _retry_after(response)
                else:
                    raise LLMRequestError(response.status_code, _error_text(response))
            if attempt < self.config.max_attempts:
                backoff = self.config.backoff_s * (2 ** (attempt - 1))
                self._sleep(min(wait if wait is not None else backoff, self.config.backoff_max_s))
        assert last_error is not None
        raise LLMTransientError(f"{last_error} (sau {self.config.max_attempts} lần thử)")

    @staticmethod
    def _parse(response: httpx.Response, latency_s: float, attempts: int) -> Completion:
        try:
            body = response.json()
            choice = body["choices"][0]
            content = choice["message"]["content"]
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise LLMResponseError(f"body không đúng dạng chat completion: {exc!r}") from None
        if not isinstance(content, str):
            raise LLMResponseError("message.content rỗng (có thể model đang ở chế độ thinking)")
        usage = body.get("usage") or {}
        return Completion(
            content=content,
            finish_reason=choice.get("finish_reason"),
            model=body.get("model"),
            prompt_tokens=usage.get("prompt_tokens"),
            completion_tokens=usage.get("completion_tokens"),
            latency_s=latency_s,
            attempts=attempts,
        )
