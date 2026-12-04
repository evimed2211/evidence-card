from __future__ import annotations

import asyncio
from collections.abc import Mapping

from bson import ObjectId

from ecac.task_queue.models import (
    MongoTaskClaim,
    MongoSuccessfulResult,
    StrategyRef,
    TaskError,
    ValidationOutcome,
)
from ecac.task_queue.mongo_store import MongoTaskStore


class AsyncMongoTaskStoreAdapter:
    def __init__(
        self,
        store: MongoTaskStore,
    ) -> None:
        self._store = store

    async def claimNext(
        self,
        *,
        worker_id: str,
        lease_seconds: int,
    ) -> MongoTaskClaim | None:
        return await asyncio.to_thread(
            self._store.claimNext,
            worker_id=worker_id,
            lease_seconds=lease_seconds,
        )

    async def listSuccessfulResults(
        self,
        *,
        after_id: ObjectId | None,
        limit: int,
    ) -> tuple[MongoSuccessfulResult, ...]:
        return await asyncio.to_thread(
            self._store.listSuccessfulResults,
            after_id=after_id,
            limit=limit,
        )

    async def assertActiveFence(
        self,
        claim: MongoTaskClaim,
    ) -> None:
        return await asyncio.to_thread(
            self._store.assertActiveFence,
            claim,
        )

    async def setStrategyRefs(
        self,
        claim: MongoTaskClaim,
        *,
        strategy_refs: Mapping[str, StrategyRef],
    ) -> None:
        return await asyncio.to_thread(
            self._store.setStrategyRefs,
            claim,
            strategy_refs=strategy_refs,
        )

    async def markPlatformSuccess(
        self,
        claim: MongoTaskClaim,
        *,
        platform: str,
    ) -> None:
        return await asyncio.to_thread(
            self._store.markPlatformSuccess,
            claim,
            platform=platform,
        )

    async def markPlatformFailed(
        self,
        claim: MongoTaskClaim,
        *,
        platform: str,
        error: TaskError,
    ) -> None:
        return await asyncio.to_thread(
            self._store.markPlatformFailed,
            claim,
            platform=platform,
            error=error,
        )

    async def markRetry(
        self,
        claim: MongoTaskClaim,
    ) -> None:
        return await asyncio.to_thread(
            self._store.markRetry,
            claim,
        )

    async def recoverExpired(
        self,
        *,
        limit: int,
    ) -> int:
        return await asyncio.to_thread(
            self._store.recoverExpired,
            limit=limit,
        )

    async def markSuccess(
        self,
        claim: MongoTaskClaim,
        *,
        release_dir: str,
    ) -> None:
        return await asyncio.to_thread(
            self._store.markSuccess,
            claim,
            release_dir=release_dir,
        )

    async def markFailed(
        self,
        claim: MongoTaskClaim,
        *,
        error: TaskError,
        validation_outcome: ValidationOutcome | None,
    ) -> None:
        return await asyncio.to_thread(
            self._store.markFailed,
            claim,
            error=error,
            validation_outcome=validation_outcome,
        )

    async def retryFailed(
        self,
        object_id: ObjectId,
    ) -> bool:
        return await asyncio.to_thread(
            self._store._retryFailedCas,
            object_id,
        )
