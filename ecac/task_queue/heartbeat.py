from __future__ import annotations

from threading import Event, Lock, Thread

from ecac.errors import EcacError
from ecac.task_queue.models import MongoTaskClaim
from ecac.task_queue.mongo_store import (
    ClaimFenceLost,
    MongoTaskStore,
)


class LeaseRenewalFailed(EcacError):
    def __init__(self) -> None:
        super().__init__(
            "lease_renewal_failed",
            "Lease heartbeat renewal failed",
        )


class LeaseHeartbeat:
    def __init__(
        self,
        *,
        store: MongoTaskStore,
        claim: MongoTaskClaim,
        lease_seconds: int,
        interval_seconds: float,
        join_timeout_seconds: float,
    ) -> None:
        if type(lease_seconds) is not int:
            raise TypeError("lease_seconds must be int")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if isinstance(interval_seconds, bool) or not isinstance(
            interval_seconds,
            (int, float),
        ):
            raise TypeError("interval_seconds must be numeric")
        if (
            interval_seconds <= 0
            or interval_seconds > lease_seconds / 3
        ):
            raise ValueError(
                "interval_seconds must be positive and at most lease/3"
            )
        if isinstance(join_timeout_seconds, bool) or not isinstance(
            join_timeout_seconds,
            (int, float),
        ):
            raise TypeError("join_timeout_seconds must be numeric")
        if join_timeout_seconds <= 0:
            raise ValueError("join_timeout_seconds must be positive")

        self._store = store
        self._claim = claim
        self._lease_seconds = lease_seconds
        self._interval_seconds = float(interval_seconds)
        self._join_timeout_seconds = float(join_timeout_seconds)
        self._stop_event = Event()
        self._lock = Lock()
        self._thread: Thread | None = None
        self._started = False
        self._renewal_failure: BaseException | None = None

    def start(self) -> None:
        with self._lock:
            if self._started:
                raise RuntimeError("lease heartbeat already started")
            self._started = True
            self._thread = Thread(
                target=self._run,
                name=(
                    "ecac-lease-heartbeat-"
                    f"{str(self._claim.object_id)[:8]}"
                ),
                daemon=True,
            )
            thread = self._thread
        thread.start()

    def _run(self) -> None:
        while not self._stop_event.wait(self._interval_seconds):
            try:
                self._store.renewLease(
                    self._claim,
                    lease_seconds=self._lease_seconds,
                )
            except BaseException as error:
                with self._lock:
                    if self._renewal_failure is None:
                        self._renewal_failure = error
                self._stop_event.set()
                return

    def assertAlive(self) -> None:
        with self._lock:
            failure = self._renewal_failure
        if failure is None:
            return
        if isinstance(failure, ClaimFenceLost):
            raise failure
        raise LeaseRenewalFailed() from failure

    def stopAndJoin(self) -> None:
        self._stop_event.set()
        with self._lock:
            thread = self._thread
        if thread is None:
            return
        thread.join(self._join_timeout_seconds)
        if thread.is_alive():
            raise EcacError(
                "heartbeat_stop_timeout",
                "Lease heartbeat thread did not stop before timeout",
            )
