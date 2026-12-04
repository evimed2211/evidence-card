"""Minimal model transport boundary for the ECAC V2 article pipeline."""

from __future__ import annotations

from typing import Protocol


class JsonTransport(Protocol):
    """Return raw assistant text requested in provider JSON-object mode."""

    def complete(self, *, system_prompt: str, user_prompt: str) -> str:
        ...
