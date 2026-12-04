"""M4 风格转换环境变量解析。

Worker 与只读状态查询共用本模块；不在导入时读取环境变量，
不调用 load_dotenv，不读取 Mongo URI 或数据库名。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
import math
import os
from pathlib import Path
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

if TYPE_CHECKING:
    from ecac.runtime import StyleConversionSettings


_DEFAULT_PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True, slots=True)
class StyleConversionStatusSettings:
    mongo_wtimeout_ms: int
    status_start_time: datetime
    timezone: ZoneInfo


def _environment(
    environment: Mapping[str, str] | None,
) -> Mapping[str, str]:
    return os.environ if environment is None else environment


def _parseBoolean(
    value: str | None,
    *,
    default: bool,
) -> bool:
    if type(default) is not bool:
        raise TypeError("default must be bool")
    if value is None:
        return default
    if type(value) is not str:
        raise TypeError("boolean value must be str or None")
    normalized = value.strip().lower()
    if normalized == "true":
        return True
    if normalized == "false":
        return False
    raise ValueError("boolean value must be true or false")


def _parsePositiveFloat(
    value: str | None,
    *,
    default: float,
) -> float:
    raw_value = str(default) if value is None else value
    if type(raw_value) is not str:
        raise TypeError("float value must be str or None")
    normalized = raw_value.strip()
    if not normalized:
        raise ValueError("float value must not be empty")
    try:
        parsed = float(normalized)
    except ValueError as error:
        raise ValueError("float value is invalid") from error
    if not math.isfinite(parsed) or parsed <= 0:
        raise ValueError("float value must be finite and positive")
    return parsed


def _parsePositiveInt(
    value: str | None,
    *,
    default: int,
) -> int:
    if type(default) is not int or default <= 0:
        raise ValueError("default must be a positive int")
    raw_value = str(default) if value is None else value
    if type(raw_value) is not str:
        raise TypeError("integer value must be str or None")
    normalized = raw_value.strip()
    if not normalized:
        raise ValueError("integer value must not be empty")
    try:
        parsed = int(normalized)
    except ValueError as error:
        raise ValueError("integer value is invalid") from error
    if parsed <= 0:
        raise ValueError("integer value must be positive")
    return parsed


def _resolveProjectPath(
    value: str | None,
    *,
    default: str,
    project_root: Path,
) -> Path:
    raw_value = default if value is None else value
    if type(raw_value) is not str:
        raise TypeError("path value must be str or None")
    normalized = raw_value.strip()
    if not normalized:
        raise ValueError("path value must not be empty")
    path = Path(normalized)
    if not path.is_absolute():
        path = project_root / path
    return path.resolve(strict=False)


def _parseStatusStartTime(
    value: str | None,
    *,
    timezone: ZoneInfo,
) -> datetime:
    if type(timezone) is not ZoneInfo:
        raise TypeError("timezone must be ZoneInfo")
    if type(value) is not str or not value.strip():
        raise ValueError("STYLE_CONVERSION_STATUS_START_TIME is required")
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as error:
        raise ValueError(
            "STYLE_CONVERSION_STATUS_START_TIME is invalid"
        ) from error
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone)
    return parsed.astimezone(timezone)


def _parseTimezone(
    environment: Mapping[str, str],
) -> ZoneInfo:
    configured_timezone = environment.get(
        "STYLE_CONVERSION_TIMEZONE",
        "Asia/Shanghai",
    )
    if configured_timezone is None:
        configured_timezone = "Asia/Shanghai"
    if type(configured_timezone) is not str:
        raise TypeError("timezone value must be str or None")
    normalized = configured_timezone.strip()
    if not normalized:
        raise ValueError("STYLE_CONVERSION_TIMEZONE must not be empty")
    return ZoneInfo(normalized)


def is_style_conversion_enabled(
    environment: Mapping[str, str] | None = None,
) -> bool:
    return _parseBoolean(
        _environment(environment).get("STYLE_CONVERSION_ENABLED"),
        default=False,
    )


def get_style_conversion_status_settings(
    environment: Mapping[str, str] | None = None,
) -> StyleConversionStatusSettings:
    resolved = _environment(environment)
    timezone_value = _parseTimezone(resolved)
    return StyleConversionStatusSettings(
        mongo_wtimeout_ms=_parsePositiveInt(
            resolved.get("STYLE_CONVERSION_MONGO_WTIMEOUT_MS"),
            default=5000,
        ),
        status_start_time=_parseStatusStartTime(
            resolved.get("STYLE_CONVERSION_STATUS_START_TIME"),
            timezone=timezone_value,
        ),
        timezone=timezone_value,
    )


def get_style_conversion_settings(
    environment: Mapping[str, str] | None = None,
    *,
    project_root: Path | None = None,
) -> "StyleConversionSettings":
    from ecac.runtime import StyleConversionSettings

    resolved = _environment(environment)
    resolved_root = (
        _DEFAULT_PROJECT_ROOT
        if project_root is None
        else project_root
    )
    status_settings = (
        get_style_conversion_status_settings(resolved)
    )
    lease_seconds = _parsePositiveInt(
        resolved.get("STYLE_CONVERSION_LEASE_SECONDS"),
        default=600,
    )
    heartbeat_interval_seconds = _parsePositiveFloat(
        resolved.get(
            "STYLE_CONVERSION_HEARTBEAT_INTERVAL_SECONDS"
        ),
        default=60,
    )
    if heartbeat_interval_seconds > lease_seconds / 3:
        raise ValueError(
            "heartbeat_interval_seconds must be <= lease_seconds / 3"
        )

    return StyleConversionSettings(
        enabled=is_style_conversion_enabled(resolved),
        markdown_root=_resolveProjectPath(
            resolved.get("STYLE_CONVERSION_MARKDOWN_ROOT"),
            default="outputs",
            project_root=resolved_root,
        ),
        convert_result_root=_resolveProjectPath(
            resolved.get("STYLE_CONVERSION_RESULT_ROOT"),
            default="convert_result",
            project_root=resolved_root,
        ),
        poll_interval_seconds=_parsePositiveFloat(
            resolved.get(
                "STYLE_CONVERSION_POLL_INTERVAL_SECONDS"
            ),
            default=5,
        ),
        lease_seconds=lease_seconds,
        heartbeat_interval_seconds=heartbeat_interval_seconds,
        recovery_interval_seconds=_parsePositiveFloat(
            resolved.get(
                "STYLE_CONVERSION_RECOVERY_INTERVAL_SECONDS"
            ),
            default=60,
        ),
        mongo_wtimeout_ms=status_settings.mongo_wtimeout_ms,
        shutdown_timeout_seconds=_parsePositiveFloat(
            resolved.get(
                "STYLE_CONVERSION_SHUTDOWN_TIMEOUT_SECONDS"
            ),
            default=30,
        ),
        status_start_time=status_settings.status_start_time,
        timezone=status_settings.timezone,
        v2_execution_timeout_seconds=_parsePositiveFloat(
            resolved.get(
                "STYLE_CONVERSION_EXECUTION_TIMEOUT_SECONDS"
            ),
            default=600,
        ),
    )
