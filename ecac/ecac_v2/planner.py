"""Shared five-platform article Planner migrated from the validated experiment."""

from __future__ import annotations

import json
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ._prompt_assets import PLANNER_SYSTEM_PROMPT
from ._strict_json import load_json_object
from .source import PreparedSource, SourceBlock
from .transport import JsonTransport


ARTICLE_PLATFORMS = frozenset(
    {"wechat", "zhihu", "baijiahao", "zsxq", "toutiao"}
)


class _StrictPlannerModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


def _validate_non_blank(value: str, *, field_name: str) -> str:
    if not value.strip():
        raise ValueError(f"{field_name} must not be blank")
    return value


def _validate_source_block_ids(value: list[str]) -> list[str]:
    if any(not item.strip() for item in value):
        raise ValueError("source_block_ids must not contain blank IDs")
    if len(set(value)) != len(value):
        raise ValueError("source_block_ids must not contain duplicate IDs")
    return value


class FactConstraint(_StrictPlannerModel):
    constraint: str = Field(min_length=1)
    source_block_ids: list[str] = Field(min_length=1)

    @field_validator("constraint")
    @classmethod
    def validate_constraint(cls, value: str) -> str:
        return _validate_non_blank(value, field_name="constraint")

    @field_validator("source_block_ids")
    @classmethod
    def validate_source_block_ids(cls, value: list[str]) -> list[str]:
        return _validate_source_block_ids(value)


class CoreValue(_StrictPlannerModel):
    statement: str = Field(min_length=1)
    source_block_ids: list[str] = Field(min_length=1)

    @field_validator("statement")
    @classmethod
    def validate_statement(cls, value: str) -> str:
        return _validate_non_blank(value, field_name="statement")

    @field_validator("source_block_ids")
    @classmethod
    def validate_source_block_ids(cls, value: list[str]) -> list[str]:
        return _validate_source_block_ids(value)


class FactContract(_StrictPlannerModel):
    must_preserve: list[FactConstraint]
    boundaries: list[FactConstraint]


class OutlineSection(_StrictPlannerModel):
    section_id: str = Field(min_length=1)
    purpose: str = Field(min_length=1)
    source_block_ids: list[str] = Field(min_length=1)

    @field_validator("section_id")
    @classmethod
    def validate_section_id(cls, value: str) -> str:
        return _validate_non_blank(value, field_name="section_id")

    @field_validator("purpose")
    @classmethod
    def validate_purpose(cls, value: str) -> str:
        return _validate_non_blank(value, field_name="purpose")

    @field_validator("source_block_ids")
    @classmethod
    def validate_source_block_ids(cls, value: list[str]) -> list[str]:
        return _validate_source_block_ids(value)


class PlannerResult(_StrictPlannerModel):
    core_value: CoreValue
    fact_contract: FactContract
    outline_logic: str = Field(min_length=1)
    article_outline: list[OutlineSection] = Field(min_length=1)

    @field_validator("outline_logic")
    @classmethod
    def validate_outline_logic(cls, value: str) -> str:
        return _validate_non_blank(value, field_name="outline_logic")

    @model_validator(mode="after")
    def validate_unique_section_ids(self) -> Self:
        section_ids = [section.section_id for section in self.article_outline]
        if len(set(section_ids)) != len(section_ids):
            raise ValueError("article_outline section_id values must be unique")
        return self


def validate_prepared_source(prepared_source: PreparedSource) -> set[str]:
    if (
        type(prepared_source) is not PreparedSource
        or type(prepared_source.title) is not str
        or not prepared_source.title.strip()
        or type(prepared_source.source_blocks) is not tuple
        or not prepared_source.source_blocks
    ):
        raise ValueError("prepared_source is invalid")
    source_block_ids: set[str] = set()
    for expected_order, block in enumerate(prepared_source.source_blocks, start=1):
        if (
            type(block) is not SourceBlock
            or type(block.block_id) is not str
            or not block.block_id.strip()
            or block.block_id in source_block_ids
            or type(block.heading) is not str
            or not block.heading.strip()
            or type(block.text) is not str
            or not block.text.strip()
            or type(block.order) is not int
            or block.order != expected_order
        ):
            raise ValueError("prepared_source is invalid")
        source_block_ids.add(block.block_id)
    return source_block_ids


def _planner_user_prompt(
    prepared_source: PreparedSource,
    platform: str,
) -> str:
    payload = {
        "target_platform": platform,
        "title": prepared_source.title,
        "source_blocks": [
            {
                "block_id": block.block_id,
                "heading": block.heading,
                "text": block.text,
                "order": block.order,
            }
            for block in prepared_source.source_blocks
        ],
    }
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def _referenced_source_groups(result: PlannerResult) -> list[list[str]]:
    groups = [result.core_value.source_block_ids]
    groups.extend(item.source_block_ids for item in result.fact_contract.must_preserve)
    groups.extend(item.source_block_ids for item in result.fact_contract.boundaries)
    groups.extend(item.source_block_ids for item in result.article_outline)
    return groups


def validate_planner_source_references(
    result: PlannerResult,
    known_source_ids: set[str],
) -> None:
    if any(
        not set(group).issubset(known_source_ids)
        for group in _referenced_source_groups(result)
    ):
        raise ValueError("PlannerResult references an unknown SourceBlock")


def plan_article(
    prepared_source: PreparedSource,
    platform: str,
    transport: JsonTransport,
) -> PlannerResult:
    if type(platform) is not str or platform not in ARTICLE_PLATFORMS:
        raise ValueError("unsupported article platform")
    known_ids = validate_prepared_source(prepared_source)
    raw_output = transport.complete(
        system_prompt=PLANNER_SYSTEM_PROMPT,
        user_prompt=_planner_user_prompt(prepared_source, platform),
    )
    result = PlannerResult.model_validate(load_json_object(raw_output))
    validate_planner_source_references(result, known_ids)
    return result
