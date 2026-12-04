"""Minimal DeepSeek chat-completions transport for ECAC V2 articles."""

from __future__ import annotations

import os
import time
from collections.abc import Mapping

import httpx
from openai import APIConnectionError, APIStatusError, OpenAI

from ._keepalive import keepalive_httpx_transport

_MAX_TECHNICAL_RETRIES = 1
_RETRY_DELAY_SECONDS = 1.0
_RETRYABLE_STATUS_CODES = frozenset({500, 502, 503, 504})


def _required(value: str | None, env_name: str) -> str:
    resolved = value if value is not None else os.getenv(env_name)
    if type(resolved) is not str or not resolved.strip():
        raise ValueError(f"{env_name} is required")
    return resolved.strip()


def _field(value: object, name: str, default: object = None) -> object:
    if isinstance(value, Mapping):
        return value.get(name, default)
    return getattr(value, name, default)


class DeepSeekChatTransport:
    """One logical JSON-object request, at most two network attempts."""

    def __init__(
        self,
        *,
        client: object | None = None,
        api_key: str | None = None,
        base_url: str | None = None,
        model: str | None = None,
    ) -> None:
        self._model = _required(model, "DEEPSEEK_MODEL_DEFAULT")
        self._client = (
            OpenAI(
                api_key=_required(api_key, "DEEPSEEK_API_KEY"),
                base_url=_required(base_url, "DEEPSEEK_BASE_URL"),
                timeout=300,
                # TCP keepalive：防止出口 NAT 回收 ~40s 无数据的连接导致 APITimeoutError
                http_client=httpx.Client(
                    transport=keepalive_httpx_transport(),
                    timeout=300,
                ),
            )
            if client is None
            else client
        )

    def complete(self, *, system_prompt: str, user_prompt: str) -> str:
        if type(system_prompt) is not str or type(user_prompt) is not str:
            raise TypeError("prompts must be str")
        if "json" not in f"{system_prompt}\n{user_prompt}".lower():
            raise ValueError("DeepSeek JSON mode requires JSON guidance")
        request_client = self._client.with_options(
            timeout=300,
            max_retries=0,
        )
        completion = self._create_with_technical_retry(
            request_client,
            system_prompt=system_prompt,
            user_prompt=user_prompt,
        )
        choices = _field(completion, "choices")
        try:
            message = _field(choices[0], "message")  # type: ignore[index]
            content = _field(message, "content")
        except (IndexError, KeyError, TypeError):
            content = None
        if type(content) is not str or not content.strip():
            raise ValueError("DeepSeek response content must be a non-empty string")
        return content

    def _create_with_technical_retry(
        self,
        request_client: object,
        *,
        system_prompt: str,
        user_prompt: str,
    ) -> object:
        attempts = 0
        while True:
            attempts += 1
            try:
                return request_client.chat.completions.create(  # type: ignore[union-attr]
                    model=self._model,
                    messages=[
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt},
                    ],
                    temperature=0.1,
                    top_p=1.0,
                    max_tokens=6144,
                    stream=False,
                    response_format={"type": "json_object"},
                    extra_body={"thinking": {"type": "disabled"}},
                )
            except APIConnectionError:
                if attempts > _MAX_TECHNICAL_RETRIES:
                    raise
            except APIStatusError as error:
                if (
                    error.status_code not in _RETRYABLE_STATUS_CODES
                    or attempts > _MAX_TECHNICAL_RETRIES
                ):
                    raise
            time.sleep(_RETRY_DELAY_SECONDS)
