from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Literal

from bson import ObjectId
from pydantic import BaseModel, ConfigDict


ValidationOutcome = Literal["passed", "failed"]


class StrategyRef(BaseModel):
    """Versioned strategy reference persisted in Mongo task documents."""

    model_config = ConfigDict(extra="forbid")

    strategy_id: str
    version: str


@dataclass(frozen=True, slots=True)
class MongoPlatformState:
    status: Literal["success", "failed"] | None
    strategy_ref: StrategyRef | None


@dataclass(frozen=True, slots=True)
class MongoTaskClaim:
    object_id: ObjectId
    title: str
    task_id: str | None
    worker_id: str
    claim_version: int
    lease_expires_at: datetime
    attempt_started_at: datetime
    retry_count: int = 0
    platforms: Mapping[str, MongoPlatformState] = field(
        default_factory=lambda: MappingProxyType({})
    )


@dataclass(frozen=True, slots=True)
class MongoSuccessfulResult:
    object_id: ObjectId
    title: str
    claim_version: int
    release_dir: str


@dataclass(frozen=True, slots=True)
class TaskError:
    stage: Literal[
        "source_loading",
        "planning",
        "composition",
        "structure_validation",
        "layout",
        "rendering",
        "staging",
        "publishing",
        "mongo_write",
        "worker_shutdown",
    ]
    code: str
    message: str


@dataclass(frozen=True, slots=True)
class StatusWindows:
    status_start_utc: datetime
    today_start_utc: datetime
    previous_hour_start_utc: datetime
    previous_hour_end_utc: datetime
    now_utc: datetime


@dataclass(frozen=True, slots=True)
class RawStatusStatistics:
    total_success: int
    today_success: int
    previous_hour_success: int
    today_failed: int
    today_validation_passed: int
    today_validation_failed: int
    terminal_total: int
