"""Strict JSON parsing shared by the V2 Planner and Writer."""

from __future__ import annotations

import json
from typing import Any


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise ValueError(f"duplicate JSON key: {key}")
        value[key] = item
    return value


def _reject_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant: {value}")


def load_json_object(raw_output: str) -> dict[str, Any]:
    """Load exactly one JSON object without repair or coercion."""

    if type(raw_output) is not str:
        raise TypeError("provider output must be str")
    value = json.loads(
        raw_output,
        object_pairs_hook=_reject_duplicate_keys,
        parse_constant=_reject_constant,
    )
    if type(value) is not dict:
        raise ValueError("provider output must be a JSON object")
    return value
