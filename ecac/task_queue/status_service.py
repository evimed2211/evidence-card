from __future__ import annotations

from datetime import (
    datetime,
    timedelta,
    timezone as datetime_timezone,
)
from zoneinfo import ZoneInfo

from ecac.task_queue.models import (
    RawStatusStatistics,
    StatusWindows,
)
from ecac.task_queue.mongo_store import MongoTaskStore


class StyleConversionStatusService:
    def __init__(
        self,
        *,
        store: MongoTaskStore,
        status_start_time: datetime,
        timezone: ZoneInfo,
    ) -> None:
        if not callable(
            getattr(store, "getStatusStatistics", None)
        ):
            raise TypeError(
                "store must provide callable getStatusStatistics"
            )
        if type(status_start_time) is not datetime:
            raise TypeError("status_start_time must be datetime")
        if status_start_time.tzinfo is None:
            raise ValueError(
                "status_start_time must be timezone-aware"
            )
        try:
            status_start_time.utcoffset()
        except Exception as error:
            raise ValueError(
                "status_start_time must be timezone-aware"
            ) from error
        if status_start_time.utcoffset() is None:
            raise ValueError(
                "status_start_time must be timezone-aware"
            )
        if type(timezone) is not ZoneInfo:
            raise TypeError("timezone must be ZoneInfo")

        self._store = store
        self._status_start_time = (
            status_start_time.astimezone(timezone)
        )
        self._timezone = timezone

    def getStatus(
        self,
        *,
        now: datetime | None = None,
    ) -> dict[str, int | float | None]:
        if now is None:
            now_local = datetime.now(self._timezone)
        else:
            if type(now) is not datetime:
                raise TypeError("now must be datetime")
            if now.tzinfo is None:
                raise ValueError("now must be timezone-aware")
            try:
                offset = now.utcoffset()
            except Exception as error:
                raise ValueError(
                    "now must be timezone-aware"
                ) from error
            if offset is None:
                raise ValueError("now must be timezone-aware")
            now_local = now.astimezone(self._timezone)

        status_start_local = self._status_start_time
        if now_local < status_start_local:
            raise ValueError(
                "now must not be before status_start_time"
            )

        today_midnight_local = now_local.replace(
            hour=0,
            minute=0,
            second=0,
            microsecond=0,
        )
        today_start_local = max(
            today_midnight_local,
            status_start_local,
        )
        previous_hour_end_local = now_local.replace(
            minute=0,
            second=0,
            microsecond=0,
        )
        candidate_previous_hour_start = (
            previous_hour_end_local
            - timedelta(hours=1)
        )
        clipped_previous_hour_start = max(
            candidate_previous_hour_start,
            status_start_local,
        )
        if (
            clipped_previous_hour_start
            >= previous_hour_end_local
        ):
            previous_hour_start_local = (
                previous_hour_end_local
            )
        else:
            previous_hour_start_local = (
                clipped_previous_hour_start
            )

        windows = StatusWindows(
            status_start_utc=(
                status_start_local.astimezone(
                    datetime_timezone.utc
                )
            ),
            today_start_utc=(
                today_start_local.astimezone(
                    datetime_timezone.utc
                )
            ),
            previous_hour_start_utc=(
                previous_hour_start_local.astimezone(
                    datetime_timezone.utc
                )
            ),
            previous_hour_end_utc=(
                previous_hour_end_local.astimezone(
                    datetime_timezone.utc
                )
            ),
            now_utc=now_local.astimezone(
                datetime_timezone.utc
            ),
        )
        raw = self._store.getStatusStatistics(windows)
        if type(raw) is not RawStatusStatistics:
            raise TypeError(
                "store must return RawStatusStatistics"
            )

        today_total = (
            raw.today_success
            + raw.today_failed
        )
        today_conversion_success_rate = (
            None
            if today_total == 0
            else round(
                raw.today_success / today_total,
                4,
            )
        )

        validation_total = (
            raw.today_validation_passed
            + raw.today_validation_failed
        )
        today_structure_validation_pass_rate = (
            None
            if validation_total == 0
            else round(
                raw.today_validation_passed
                / validation_total,
                4,
            )
        )

        realtime_avg_seconds_per_task = (
            None
            if raw.terminal_total == 0
            else round(
                (
                    now_local
                    - status_start_local
                ).total_seconds()
                / raw.terminal_total,
                3,
            )
        )

        return {
            "total_converted_count": raw.total_success,
            "today_converted_count": raw.today_success,
            "previous_hour_converted_count": (
                raw.previous_hour_success
            ),
            "today_conversion_success_rate": (
                today_conversion_success_rate
            ),
            "today_structure_validation_pass_rate": (
                today_structure_validation_pass_rate
            ),
            "realtime_avg_seconds_per_task": (
                realtime_avg_seconds_per_task
            ),
        }
