"""ChatClient với HTTP giả lập (httpx.MockTransport): không cần vLLM hay GPU."""

import json
from dataclasses import replace

import httpx
import pytest

from src.llm_client import ChatClient, LLMRequestError, LLMResponseError, LLMTransientError
from tests.conftest import TEST_LLM

MESSAGES = [{"role": "user", "content": "x"}]
MAX_TOKENS = 384
FORMAT = {"type": "json_schema", "json_schema": {"name": "absa_predictions", "schema": {}, "strict": True}}


def completion_body(content='{"predictions": []}', finish_reason="stop") -> dict:
    return {
        "model": "qwen3.5-2b",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": finish_reason}],
        "usage": {"prompt_tokens": 420, "completion_tokens": 12},
    }


class Server:
    """Trả lần lượt các response (hoặc exception) đã định sẵn và ghi lại request."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def make_client(server: Server, **config) -> tuple[ChatClient, list[float]]:
    sleeps: list[float] = []
    cfg = replace(TEST_LLM, **config)
    http = httpx.Client(base_url=cfg.base_url, transport=httpx.MockTransport(server))
    return ChatClient(cfg, http_client=http, sleep=sleeps.append), sleeps


def test_success_and_payload():
    server = Server(httpx.Response(200, json=completion_body()))
    client, sleeps = make_client(server)

    completion = client.complete(MESSAGES, FORMAT, max_tokens=256)

    assert completion.content == '{"predictions": []}'
    assert completion.finish_reason == "stop" and completion.attempts == 1
    assert (completion.prompt_tokens, completion.completion_tokens) == (420, 12)
    request = server.requests[0]
    assert request.url.path == "/v1/chat/completions"
    payload = json.loads(request.content)
    assert payload["response_format"] == FORMAT
    assert payload["chat_template_kwargs"] == {"enable_thinking": False}
    assert payload["temperature"] == 0.0 and payload["max_tokens"] == 256
    assert not {"guided_json", "guided_decoding_backend"} & payload.keys()  # tham số đã bị vLLM bỏ
    assert sleeps == []


def test_finish_reason_length_is_reported():
    server = Server(httpx.Response(200, json=completion_body('{"predictions": [', "length")))
    client, _ = make_client(server)
    assert client.complete(MESSAGES, FORMAT, MAX_TOKENS).finish_reason == "length"


@pytest.mark.parametrize("status", [400, 404, 422])
def test_client_errors_are_not_retried(status):
    server = Server(httpx.Response(status, json={"error": {"message": "prompt too long"}}))
    client, sleeps = make_client(server)
    with pytest.raises(LLMRequestError, match=f"HTTP {status}: prompt too long") as exc:
        client.complete(MESSAGES, FORMAT, MAX_TOKENS)
    assert exc.value.status_code == status
    assert len(server.requests) == 1 and sleeps == []


@pytest.mark.parametrize("status", [429, 500, 503])
def test_transient_status_is_retried_then_succeeds(status):
    server = Server(httpx.Response(status), httpx.Response(200, json=completion_body()))
    client, sleeps = make_client(server)
    completion = client.complete(MESSAGES, FORMAT, MAX_TOKENS)
    assert completion.attempts == 2
    assert sleeps == [1.0]


def test_retry_after_header_is_respected_but_capped():
    server = Server(
        httpx.Response(429, headers={"Retry-After": "3"}),
        httpx.Response(503, headers={"Retry-After": "120"}),
        httpx.Response(200, json=completion_body()),
    )
    client, sleeps = make_client(server)
    client.complete(MESSAGES, FORMAT, MAX_TOKENS)
    assert sleeps == [3.0, 8.0]


def test_transient_errors_stop_after_max_attempts():
    server = Server(*(httpx.Response(500) for _ in range(3)))
    client, sleeps = make_client(server)
    with pytest.raises(LLMTransientError, match="sau 3 lần thử"):
        client.complete(MESSAGES, FORMAT, MAX_TOKENS)
    assert len(server.requests) == 3
    assert sleeps == [1.0, 2.0]  # không ngủ sau lần cuối


@pytest.mark.parametrize(
    "error",
    [httpx.ReadTimeout("read timed out"), httpx.ConnectError("connection refused"), httpx.RemoteProtocolError("x")],
)
def test_timeout_and_connection_failure_are_transient(error):
    server = Server(error, error)
    client, _ = make_client(server, max_attempts=2)
    with pytest.raises(LLMTransientError):
        client.complete(MESSAGES, FORMAT, MAX_TOKENS)
    assert len(server.requests) == 2


@pytest.mark.parametrize(
    "body",
    [
        {"choices": []},
        {"object": "error"},
        completion_body(content=None),  # model chỉ sinh reasoning, không có content
    ],
)
def test_malformed_success_body_is_response_error(body):
    server = Server(httpx.Response(200, json=body))
    client, _ = make_client(server)
    with pytest.raises(LLMResponseError):
        client.complete(MESSAGES, FORMAT, MAX_TOKENS)
    assert len(server.requests) == 1


def test_non_json_success_body_is_response_error():
    server = Server(httpx.Response(200, text="<html>proxy</html>"))
    client, _ = make_client(server)
    with pytest.raises(LLMResponseError):
        client.complete(MESSAGES, FORMAT, MAX_TOKENS)


def test_health():
    client, _ = make_client(Server(httpx.Response(200)))
    assert client.health() is True
    client, _ = make_client(Server(httpx.ConnectError("down")))
    assert client.health() is False
