"""Real DeepSeek httpx transport for the ECAC V2 XHS text pipeline."""

from __future__ import annotations

import os
import time

import httpx

from ._keepalive import keepalive_httpx_transport

_MODEL = "deepseek-v4-pro"
_TIMEOUT = httpx.Timeout(300.0)
_MAX_TECHNICAL_RETRIES = 1
_RETRY_DELAY_SECONDS = 1.0
_RETRYABLE_STATUS_CODES = frozenset({500, 502, 503, 504})
_TRANSIENT_NETWORK_ERRORS = (
    httpx.TimeoutException,
    httpx.ConnectError,
    httpx.ReadError,
    httpx.RemoteProtocolError,
)


def _required(value: str | None, env_name: str) -> str:
    resolved = value if value is not None else os.getenv(env_name)
    if type(resolved) is not str or not resolved.strip():
        raise ValueError(f"{env_name} is required")
    return resolved.strip()


class XhsDeepSeekTransport:
    """One logical chat-completions request, at most two network attempts."""

    def __init__(
        self,
        *,
        client: httpx.Client | None = None,
        api_key: str | None = None,
        base_url: str | None = None,
    ) -> None:
        self._api_key = _required(api_key, "DEEPSEEK_API_KEY")
        base_url = _required(base_url, "DEEPSEEK_BASE_URL").rstrip("/")
        self._endpoint = f"{base_url}/chat/completions"
        self._client = (
            httpx.Client(
                timeout=_TIMEOUT,
                follow_redirects=False,
                trust_env=False,
                # TCP keepalive：防止出口 NAT 回收 ~40s 无数据的连接导致 ReadTimeout
                transport=keepalive_httpx_transport(retries=0),
            )
            if client is None
            else client
        )

    def complete(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
    ) -> str:
        if type(system_prompt) is not str or type(user_prompt) is not str:
            raise TypeError("prompts must be str")
        response = self._post_with_technical_retry(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
        )
        envelope = response.json()
        if type(envelope) is not dict:
            raise ValueError("DeepSeek response must be a JSON object")
        if envelope.get("model") != _MODEL:
            raise ValueError("DeepSeek response model mismatch")
        choices = envelope.get("choices")
        if type(choices) is not list or not choices:
            raise ValueError("DeepSeek response choices must be nonempty")
        first_choice = choices[0]
        message = first_choice.get("message") if type(first_choice) is dict else None
        content = message.get("content") if type(message) is dict else None
        if type(content) is not str or not content.strip():
            raise ValueError("DeepSeek response content must be a non-empty string")
        return content

    def _post_with_technical_retry(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
    ) -> httpx.Response:
        attempts = 0
        while True:
            attempts += 1
            try:
                response = self._client.post(
                    self._endpoint,
                    headers={
                        "Authorization": f"Bearer {self._api_key}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "model": _MODEL,
                        "thinking": {"type": "disabled"},
                        "stream": False,
                        "max_tokens": 8192,
                        "response_format": {"type": "json_object"},
                        "messages": [
                            {"role": "system", "content": system_prompt},
                            {"role": "user", "content": user_prompt},
                        ],
                        "temperature": 0,
                    },
                )
                response.raise_for_status()
            except _TRANSIENT_NETWORK_ERRORS:
                if attempts > _MAX_TECHNICAL_RETRIES:
                    raise
            except httpx.HTTPStatusError as error:
                if (
                    error.response.status_code not in _RETRYABLE_STATUS_CODES
                    or attempts > _MAX_TECHNICAL_RETRIES
                ):
                    raise
            else:
                return response
            time.sleep(_RETRY_DELAY_SECONDS)
