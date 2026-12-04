from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable
from uuid import UUID

from ecac.errors import EcacError
from ecac.task_queue.async_adapter import AsyncMongoTaskStoreAdapter
from ecac.task_queue.heartbeat import LeaseHeartbeat
from ecac.task_queue.models import MongoTaskClaim
from ecac.task_queue.service import ConversionTaskService


def _positiveNumber(value: object, *, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be numeric")
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return float(value)


def _logControlFailure(error_code: str) -> None:
    logging.getLogger(__name__).warning(
        "ECAC worker control operation failed",
        extra={"ecac_error_code": error_code},
    )


def _isHeartbeatStopTimeout(error: BaseException) -> bool:
    return (
        isinstance(error, EcacError)
        and error.code == "heartbeat_stop_timeout"
    )


class EcacWorker:
    def __init__(
        self,
        *,
        store: AsyncMongoTaskStoreAdapter,
        service: ConversionTaskService,
        heartbeat_factory: Callable[
            [MongoTaskClaim],
            LeaseHeartbeat,
        ],
        poll_interval_seconds: float,
        lease_seconds: int,
        recovery_interval_seconds: float,
        worker_id_factory: Callable[[], UUID] | None = None,
    ) -> None:
        if not callable(heartbeat_factory):
            raise TypeError("heartbeat_factory must be callable")
        poll_interval = _positiveNumber(
            poll_interval_seconds,
            name="poll_interval_seconds",
        )
        if type(lease_seconds) is not int:
            raise TypeError("lease_seconds must be int")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        recovery_interval = _positiveNumber(
            recovery_interval_seconds,
            name="recovery_interval_seconds",
        )

        factory = worker_id_factory or uuid.uuid4
        worker_uuid = factory()
        if type(worker_uuid) is not UUID:
            raise TypeError("worker_id_factory must return UUID")
        if (
            worker_uuid.version != 4
            or worker_uuid.variant != uuid.RFC_4122
        ):
            raise ValueError("worker_id_factory must return RFC 4122 UUID4")

        self._store = store
        self._service = service
        self._heartbeat_factory = heartbeat_factory
        self._poll_interval_seconds = poll_interval
        self._lease_seconds = lease_seconds
        self._recovery_interval_seconds = recovery_interval
        self._worker_id = str(worker_uuid)
        self._stop_event = asyncio.Event()
        self._run_task: asyncio.Task | None = None
        self._running = False
        self._active_heartbeat: LeaseHeartbeat | None = None

    @property
    def workerId(self) -> str:
        return self._worker_id

    async def run(self) -> None:
        if self._running:
            raise RuntimeError("ECAC worker is already running")
        self._running = True
        self._run_task = asyncio.current_task()
        loop = asyncio.get_running_loop()
        next_recovery_at = loop.time()
        try:
            while not self._stop_event.is_set():
                if loop.time() >= next_recovery_at:
                    try:
                        await self._store.recoverExpired(limit=1)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        _logControlFailure("recovery_failed")
                        await self._waitForStopOrTimeout(
                            self._poll_interval_seconds
                        )
                        continue
                    next_recovery_at = (
                        loop.time()
                        + self._recovery_interval_seconds
                    )

                if self._stop_event.is_set():
                    break
                try:
                    claim = await self._store.claimNext(
                        worker_id=self._worker_id,
                        lease_seconds=self._lease_seconds,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    _logControlFailure("claim_failed")
                    await self._waitForStopOrTimeout(
                        self._poll_interval_seconds
                    )
                    continue

                if claim is None:
                    await self._waitForStopOrTimeout(
                        self._poll_interval_seconds
                    )
                    continue

                try:
                    await self._executeClaim(claim)
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    if _isHeartbeatStopTimeout(error):
                        raise
                    _logControlFailure("claim_execution_failed")
                    await self._waitForStopOrTimeout(
                        self._poll_interval_seconds
                    )
        finally:
            heartbeat = self._active_heartbeat
            try:
                if heartbeat is not None:
                    heartbeat.stopAndJoin()
            finally:
                self._active_heartbeat = None
                self._running = False
                self._run_task = None

    async def _executeClaim(
        self,
        claim: MongoTaskClaim,
    ) -> None:
        heartbeat = self._heartbeat_factory(claim)
        self._active_heartbeat = heartbeat
        try:
            heartbeat.start()
            await self._service.executeClaim(claim, heartbeat)
        finally:
            try:
                heartbeat.stopAndJoin()
            finally:
                if self._active_heartbeat is heartbeat:
                    self._active_heartbeat = None

    async def _waitForStopOrTimeout(
        self,
        timeout_seconds: float,
    ) -> None:
        try:
            await asyncio.wait_for(
                self._stop_event.wait(),
                timeout=timeout_seconds,
            )
        except TimeoutError:
            pass

    async def stop(self) -> None:
        self._stop_event.set()
        run_task = self._run_task
        if run_task is None:
            return
        if run_task is asyncio.current_task():
            return
        await run_task
