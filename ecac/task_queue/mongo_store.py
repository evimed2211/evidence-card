from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from types import MappingProxyType

from bson import ObjectId
from bson.int64 import Int64
from pymongo import ASCENDING, ReadPreference, ReturnDocument
from pymongo.collection import Collection
from pymongo.errors import ConnectionFailure, WTimeoutError
from pymongo.write_concern import WriteConcern

from ecac.errors import EcacError
from ecac.task_queue.models import (
    MongoPlatformState,
    MongoSuccessfulResult,
    MongoTaskClaim,
    RawStatusStatistics,
    StrategyRef,
    StatusWindows,
    TaskError,
    ValidationOutcome,
)

MAX_AUTOMATIC_RETRIES = 1
_LEGACY_MAX_RETRY_COUNT = 3
_SUCCESS_RESULT_PAGE_LIMIT = 1000


_SCHEMA_V2_PLATFORMS = (
    "xiaohongshu",
    "wechat",
    "zhihu",
    "baijiahao",
    "zsxq",
    "toutiao",
)


_RETRYABLE_ERROR_CODES = (
    "llm_timeout",
    "render_timeout",
    "temporary_mongo_error",
    "temporary_filesystem_error",
    "worker_interrupted",
)


class ClaimFenceLost(EcacError):
    def __init__(self) -> None:
        super().__init__(
            "claim_fence_lost",
            "Mongo claim ownership or lease is no longer active",
        )


def _invalidTaskContract() -> EcacError:
    return EcacError(
        "invalid_task_contract",
        "Mongo claim document does not match the ECAC contract",
    )


def _mongoWriteOutcomeUnknown() -> EcacError:
    return EcacError(
        "mongo_write_outcome_unknown",
        "Mongo write outcome is unknown",
    )


def _leaseExpiryExpression(lease_seconds: int) -> dict[str, list[object]]:
    return {"$add": ["$$NOW", lease_seconds * 1000]}


def _statusStatisticsInvalid() -> EcacError:
    return EcacError(
        "status_statistics_invalid",
        "Mongo status statistics are invalid",
    )


def _parseUtcDatetime(value: object) -> datetime:
    if type(value) is not datetime or value.tzinfo is None:
        raise _invalidTaskContract()
    try:
        offset = value.utcoffset()
    except Exception as error:
        raise _invalidTaskContract() from error
    if offset is None or offset != timedelta(0):
        raise _invalidTaskContract()
    return value.astimezone(timezone.utc)


def _parseClaimDocument(
    document: object,
    *,
    worker_id: str,
) -> MongoTaskClaim:
    if type(document) is not dict:
        raise _invalidTaskContract()
    object_id = document.get("_id")
    title = document.get("title")
    if (
        type(object_id) is not ObjectId
        or document.get("status") != "processing"
        or type(title) is not str
        or title == ""
        or "task_id" not in document
    ):
        raise _invalidTaskContract()
    task_id = document["task_id"]
    if task_id is not None and type(task_id) is not str:
        raise _invalidTaskContract()
    ecac = document.get("ecac")
    if type(ecac) is not dict:
        raise _invalidTaskContract()
    schema_version = ecac.get("schema_version")
    claim_version = ecac.get("claim_version")
    document_worker_id = ecac.get("worker_id")
    retry_count = ecac.get("retry_count")
    platforms = ecac.get("platforms")
    if (
        type(schema_version) is not int
        or schema_version != 2
        or type(claim_version) not in (int, Int64)
        or claim_version < 1
        or type(retry_count) not in (int, Int64)
        or retry_count < 0
        or retry_count > _LEGACY_MAX_RETRY_COUNT
        or type(document_worker_id) is not str
        or document_worker_id != worker_id
        or set(ecac) != {
            "schema_version",
            "claim_version",
            "retry_count",
            "worker_id",
            "lease_expires_at",
            "attempt_started_at",
            "finished_at",
            "error",
            "platforms",
        }
        or ecac.get("finished_at") is not None
        or ecac.get("error") is not None
        or type(platforms) is not dict
        or set(platforms) != set(_SCHEMA_V2_PLATFORMS)
    ):
        raise _invalidTaskContract()
    populated_strategy_count = 0
    parsed_platforms: dict[str, MongoPlatformState] = {}
    for platform in _SCHEMA_V2_PLATFORMS:
        platform_state = platforms.get(platform)
        if (
            type(platform_state) is not dict
            or set(platform_state) != {
                "status",
                "strategy_id",
                "strategy_version",
                "error",
            }
            or platform_state.get("status")
            not in (None, "success", "failed")
        ):
            raise _invalidTaskContract()
        strategy_id = platform_state.get("strategy_id")
        strategy_version = platform_state.get("strategy_version")
        both_empty = strategy_id is None and strategy_version is None
        both_populated = (
            type(strategy_id) is str
            and strategy_id != ""
            and type(strategy_version) is str
            and strategy_version != ""
        )
        if not both_empty and not both_populated:
            raise _invalidTaskContract()
        if both_populated:
            populated_strategy_count += 1
        platform_error = platform_state.get("error")
        if platform_state["status"] in (None, "success"):
            if platform_error is not None:
                raise _invalidTaskContract()
        else:
            if (
                type(platform_error) is not dict
                or set(platform_error) != {
                    "stage",
                    "code",
                    "message",
                    "occurred_at",
                }
                or type(platform_error.get("stage")) is not str
                or type(platform_error.get("code")) is not str
                or type(platform_error.get("message")) is not str
            ):
                raise _invalidTaskContract()
            _parseUtcDatetime(platform_error.get("occurred_at"))
        parsed_platforms[platform] = MongoPlatformState(
            status=platform_state["status"],
            strategy_ref=(
                StrategyRef(
                    strategy_id=strategy_id,
                    version=strategy_version,
                )
                if both_populated
                else None
            ),
        )
    if populated_strategy_count not in (0, len(_SCHEMA_V2_PLATFORMS)):
        raise _invalidTaskContract()
    normalized_claim_version = int(claim_version)
    return MongoTaskClaim(
        object_id=object_id,
        title=title,
        task_id=task_id,
        worker_id=document_worker_id,
        claim_version=normalized_claim_version,
        lease_expires_at=_parseUtcDatetime(
            ecac.get("lease_expires_at")
        ),
        attempt_started_at=_parseUtcDatetime(
            ecac.get("attempt_started_at")
        ),
        retry_count=int(retry_count),
        platforms=MappingProxyType(parsed_platforms),
    )


def _parseSuccessfulResult(
    document: object,
) -> MongoSuccessfulResult | None:
    if type(document) is not dict:
        return None
    object_id = document.get("_id")
    title = document.get("title")
    ecac = document.get("ecac")
    if (
        type(object_id) is not ObjectId
        or type(title) is not str
        or title == ""
        or type(ecac) is not dict
    ):
        return None
    schema_version = ecac.get("schema_version")
    claim_version = ecac.get("claim_version")
    result = ecac.get("result")
    if (
        type(schema_version) not in (int, Int64)
        or schema_version not in (1, 2)
        or type(claim_version) not in (int, Int64)
        or claim_version <= 0
        or type(result) is not dict
    ):
        return None
    release_dir = result.get("release_dir")
    expected_release_dir = (
        f"releases/{title}"
        if schema_version == 2
        else f"releases/{object_id}/fence-{int(claim_version)}"
    )
    if (
        type(release_dir) is not str
        or release_dir != expected_release_dir
    ):
        return None
    return MongoSuccessfulResult(
        object_id=object_id,
        title=title,
        claim_version=int(claim_version),
        release_dir=release_dir,
    )


def _bsonTypeIs(field_path: str, bson_type: str) -> dict:
    return {"$eq": [{"$type": field_path}, bson_type]}


def _bsonTypeIn(
    field_path: str,
    bson_types: tuple[str, ...],
) -> dict:
    return {"$in": [{"$type": field_path}, bson_types]}


def _ownershipFilter(claim: MongoTaskClaim) -> dict:
    return {
        "_id": claim.object_id,
        "status": "processing",
        "ecac.schema_version": 2,
        "ecac.worker_id": claim.worker_id,
        "ecac.claim_version": claim.claim_version,
        "$expr": {
            "$and": [
                _bsonTypeIs("$status", "string"),
                _bsonTypeIs("$ecac", "object"),
                _bsonTypeIs("$ecac.worker_id", "string"),
                _bsonTypeIn(
                    "$ecac.claim_version",
                    ("int", "long"),
                ),
                _bsonTypeIs(
                    "$ecac.lease_expires_at",
                    "date",
                ),
                {
                    "$gt": [
                        "$ecac.lease_expires_at",
                        "$$NOW",
                    ]
                },
            ]
        },
    }


def _schemaV2InitialPlatforms() -> dict[str, dict[str, object]]:
    return {
        platform: {
            "status": None,
            "strategy_id": None,
            "strategy_version": None,
            "error": None,
        }
        for platform in _SCHEMA_V2_PLATFORMS
    }


def _parseStrategyRefs(
    strategy_refs: Mapping[str, StrategyRef],
) -> dict[str, StrategyRef]:
    if not isinstance(strategy_refs, Mapping):
        raise TypeError("strategy_refs must be a mapping")
    if set(strategy_refs) != set(_SCHEMA_V2_PLATFORMS):
        raise _invalidTaskContract()
    parsed: dict[str, StrategyRef] = {}
    for platform in _SCHEMA_V2_PLATFORMS:
        strategy_ref = strategy_refs[platform]
        if (
            type(strategy_ref) is not StrategyRef
            or strategy_ref.strategy_id == ""
            or strategy_ref.version == ""
        ):
            raise _invalidTaskContract()
        parsed[platform] = strategy_ref
    return parsed


def _requirePlatform(platform: str) -> None:
    if type(platform) is not str:
        raise TypeError("platform must be str")
    if platform not in _SCHEMA_V2_PLATFORMS:
        raise _invalidTaskContract()


def _documentMatchesClaim(
    document: object,
    claim: MongoTaskClaim,
) -> bool:
    if type(document) is not dict:
        return False
    ecac = document.get("ecac")
    return (
        document.get("_id") == claim.object_id
        and document.get("status") == "processing"
        and type(ecac) is dict
        and ecac.get("schema_version") == 2
        and ecac.get("worker_id") == claim.worker_id
        and ecac.get("claim_version") == claim.claim_version
        and type(ecac.get("lease_expires_at")) is datetime
    )


def _platformState(
    document: object,
    *,
    platform: str,
) -> dict | None:
    if type(document) is not dict:
        return None
    ecac = document.get("ecac")
    if type(ecac) is not dict:
        return None
    platforms = ecac.get("platforms")
    if type(platforms) is not dict:
        return None
    state = platforms.get(platform)
    if type(state) is not dict:
        return None
    return state


def _platformTargetReached(
    state: dict | None,
    *,
    status: str,
    error: TaskError | None,
) -> bool:
    if state is None or state.get("status") != status:
        return False
    if status == "success":
        return state.get("error") is None
    stored_error = state.get("error")
    return (
        type(stored_error) is dict
        and set(stored_error) == {
            "stage",
            "code",
            "message",
            "occurred_at",
        }
        and error is not None
        and stored_error.get("stage") == error.stage
        and stored_error.get("code") == error.code
        and stored_error.get("message") == error.message
    )


def _platformStillWritable(state: dict | None) -> bool:
    if state is None:
        return False
    return (
        state.get("status") in (None, "failed")
        and type(state.get("strategy_id")) is str
        and state.get("strategy_id") != ""
        and type(state.get("strategy_version")) is str
        and state.get("strategy_version") != ""
    )


class MongoTaskStore:
    def __init__(
        self,
        collection: Collection,
        *,
        wtimeout_ms: int,
    ) -> None:
        self._collection = collection.with_options(
            codec_options=collection.codec_options.with_options(
                tz_aware=True,
                tzinfo=timezone.utc,
            ),
            read_preference=ReadPreference.PRIMARY,
            write_concern=WriteConcern(
                w="majority",
                wtimeout=wtimeout_ms,
            ),
        )

    def getStatusStatistics(
        self,
        windows: StatusWindows,
    ) -> RawStatusStatistics:
        if type(windows) is not StatusWindows:
            raise TypeError("windows must be StatusWindows")

        values = (
            windows.status_start_utc,
            windows.today_start_utc,
            windows.previous_hour_start_utc,
            windows.previous_hour_end_utc,
            windows.now_utc,
        )
        for value in values:
            if type(value) is not datetime or value.tzinfo is None:
                raise ValueError(
                    "status windows must be timezone-aware UTC datetimes"
                )
            try:
                offset = value.utcoffset()
            except Exception as error:
                raise ValueError(
                    "status windows must be timezone-aware UTC datetimes"
                ) from error
            if offset != timedelta(0):
                raise ValueError(
                    "status windows must be timezone-aware UTC datetimes"
                )

        if not (
            windows.status_start_utc
            <= windows.today_start_utc
            <= windows.now_utc
        ):
            raise ValueError("today status window is invalid")
        if not (
            windows.previous_hour_start_utc
            <= windows.previous_hour_end_utc
            <= windows.now_utc
        ):
            raise ValueError("previous hour status window is invalid")

        finished_at = "$ecac.finished_at"
        today_window = (
            {"$gte": [finished_at, windows.today_start_utc]},
            {"$lt": [finished_at, windows.now_utc]},
        )
        previous_hour_window = (
            {
                "$gte": [
                    finished_at,
                    windows.previous_hour_start_utc,
                ]
            },
            {
                "$lt": [
                    finished_at,
                    windows.previous_hour_end_utc,
                ]
            },
        )
        terminal_status = {
            "$in": ["$status", ("success", "failed")]
        }
        post_validation_stages = (
            "layout",
            "rendering",
            "staging",
            "publishing",
        )

        def platformValidationPassed(platform: str) -> dict:
            platform_status = f"$ecac.platforms.{platform}.status"
            platform_error_stage = (
                f"$ecac.platforms.{platform}.error.stage"
            )
            return {
                "$or": [
                    {"$eq": [platform_status, "success"]},
                    {
                        "$and": [
                            {"$eq": [platform_status, "failed"]},
                            {
                                "$in": [
                                    platform_error_stage,
                                    post_validation_stages,
                                ]
                            },
                        ]
                    },
                ]
            }

        def platformValidationFailed(platform: str) -> dict:
            platform_status = f"$ecac.platforms.{platform}.status"
            platform_error_stage = (
                f"$ecac.platforms.{platform}.error.stage"
            )
            return {
                "$and": [
                    {"$eq": [platform_status, "failed"]},
                    {
                        "$eq": [
                            platform_error_stage,
                            "structure_validation",
                        ]
                    },
                ]
            }

        def conditionalSum(condition: dict) -> dict:
            return {"$sum": {"$cond": [condition, 1, 0]}}

        def todayPlatformSum(conditions: tuple[dict, ...]) -> dict:
            return {
                "$sum": {
                    "$cond": [
                        {"$and": [*today_window]},
                        {
                            "$add": [
                                {"$cond": [condition, 1, 0]}
                                for condition in conditions
                            ]
                        },
                        0,
                    ]
                }
            }

        pipeline = [
            {
                "$match": {
                    "$expr": {
                        "$and": [
                            _bsonTypeIs("$status", "string"),
                            _bsonTypeIs("$ecac", "object"),
                            _bsonTypeIn(
                                "$ecac.schema_version",
                                ("int", "long"),
                            ),
                            {
                                "$eq": [
                                    "$ecac.schema_version",
                                    2,
                                ]
                            },
                            terminal_status,
                            _bsonTypeIs(
                                finished_at,
                                "date",
                            ),
                            {
                                "$gte": [
                                    finished_at,
                                    windows.status_start_utc,
                                ]
                            },
                            {
                                "$lt": [
                                    finished_at,
                                    windows.now_utc,
                                ]
                            },
                        ]
                    }
                }
            },
            {
                "$group": {
                    "_id": None,
                    "total_success": conditionalSum(
                        {"$eq": ["$status", "success"]}
                    ),
                    "today_success": conditionalSum(
                        {
                            "$and": [
                                {"$eq": ["$status", "success"]},
                                *today_window,
                            ]
                        }
                    ),
                    "previous_hour_success": conditionalSum(
                        {
                            "$and": [
                                {"$eq": ["$status", "success"]},
                                *previous_hour_window,
                            ]
                        }
                    ),
                    "today_failed": conditionalSum(
                        {
                            "$and": [
                                {"$eq": ["$status", "failed"]},
                                *today_window,
                            ]
                        }
                    ),
                    "today_validation_passed": todayPlatformSum(
                        tuple(
                            platformValidationPassed(platform)
                            for platform in _SCHEMA_V2_PLATFORMS
                        )
                    ),
                    "today_validation_failed": todayPlatformSum(
                        tuple(
                            platformValidationFailed(platform)
                            for platform in _SCHEMA_V2_PLATFORMS
                        )
                    ),
                    "terminal_total": conditionalSum(
                        terminal_status
                    ),
                }
            },
        ]

        documents = list(self._collection.aggregate(pipeline))
        if documents == []:
            return RawStatusStatistics(
                total_success=0,
                today_success=0,
                previous_hour_success=0,
                today_failed=0,
                today_validation_passed=0,
                today_validation_failed=0,
                terminal_total=0,
            )
        if len(documents) != 1 or type(documents[0]) is not dict:
            raise _statusStatisticsInvalid()

        document = documents[0]
        fields = (
            "total_success",
            "today_success",
            "previous_hour_success",
            "today_failed",
            "today_validation_passed",
            "today_validation_failed",
            "terminal_total",
        )
        parsed: dict[str, int] = {}
        for field in fields:
            if field not in document:
                raise _statusStatisticsInvalid()
            value = document[field]
            if type(value) not in (int, Int64) or value < 0:
                raise _statusStatisticsInvalid()
            parsed[field] = int(value)

        return RawStatusStatistics(**parsed)

    def listSuccessfulResults(
        self,
        *,
        after_id: ObjectId | None,
        limit: int,
    ) -> tuple[MongoSuccessfulResult, ...]:
        if after_id is not None and type(after_id) is not ObjectId:
            raise TypeError("after_id must be ObjectId or None")
        if type(limit) is not int or isinstance(limit, bool):
            raise TypeError("limit must be int")
        if limit <= 0:
            raise ValueError("limit must be positive")
        if limit > _SUCCESS_RESULT_PAGE_LIMIT:
            raise ValueError("limit exceeds the maximum page size")

        object_id_expression = {
            "$convert": {
                "input": "$_id",
                "to": "string",
                "onError": "",
                "onNull": "",
            }
        }
        claim_version_expression = {
            "$convert": {
                "input": "$ecac.claim_version",
                "to": "string",
                "onError": "",
                "onNull": "",
            }
        }
        title_expression = {
            "$convert": {
                "input": "$title",
                "to": "string",
                "onError": "",
                "onNull": "",
            }
        }
        canonical_release_expression = {
            "$concat": ["releases/", title_expression]
        }
        legacy_release_expression = {
            "$concat": [
                "releases/",
                object_id_expression,
                "/fence-",
                claim_version_expression,
            ]
        }
        filter_document = {
            "status": "success",
            "$expr": {
                "$and": [
                    _bsonTypeIs("$_id", "objectId"),
                    _bsonTypeIs("$status", "string"),
                    _bsonTypeIs("$title", "string"),
                    {"$ne": ["$title", ""]},
                    _bsonTypeIs("$ecac", "object"),
                    _bsonTypeIn(
                        "$ecac.schema_version",
                        ("int", "long"),
                    ),
                    _bsonTypeIn(
                        "$ecac.claim_version",
                        ("int", "long"),
                    ),
                    {"$gte": ["$ecac.claim_version", 1]},
                    _bsonTypeIs("$ecac.result", "object"),
                    _bsonTypeIs(
                        "$ecac.result.release_dir",
                        "string",
                    ),
                    {
                        "$or": [
                            {
                                "$and": [
                                    {
                                        "$eq": [
                                            "$ecac.schema_version",
                                            2,
                                        ]
                                    },
                                    {
                                        "$eq": [
                                            "$ecac.result.release_dir",
                                            canonical_release_expression,
                                        ]
                                    },
                                ]
                            },
                            {
                                "$and": [
                                    {
                                        "$eq": [
                                            "$ecac.schema_version",
                                            1,
                                        ]
                                    },
                                    {
                                        "$eq": [
                                            "$ecac.result.release_dir",
                                            legacy_release_expression,
                                        ]
                                    },
                                ]
                            },
                        ]
                    },
                ]
            },
        }
        if after_id is not None:
            filter_document["_id"] = {"$gt": after_id}

        projection = {
            "_id": 1,
            "title": 1,
            "ecac.schema_version": 1,
            "ecac.claim_version": 1,
            "ecac.result.release_dir": 1,
        }
        cursor = self._collection.find(
            filter_document,
            projection,
        ).sort("_id", ASCENDING).limit(limit)
        results: list[MongoSuccessfulResult] = []
        for document in cursor:
            parsed = _parseSuccessfulResult(document)
            if parsed is not None:
                results.append(parsed)
        return tuple(results)

    def claimNext(
        self,
        *,
        worker_id: str,
        lease_seconds: int,
    ) -> MongoTaskClaim | None:
        retry_claim = self._claimRetry(
            worker_id=worker_id,
            lease_seconds=lease_seconds,
        )
        if retry_claim is not None:
            return retry_claim
        pending_claim = self._claimPending(
            worker_id=worker_id,
            lease_seconds=lease_seconds,
        )
        if pending_claim is not None:
            return pending_claim
        return self._claimResetPending(
            worker_id=worker_id,
            lease_seconds=lease_seconds,
        )

    def _claimRetry(
        self,
        *,
        worker_id: str,
        lease_seconds: int,
    ) -> MongoTaskClaim | None:
        filter_document = {
            "status": "retry",
            "ecac.schema_version": 2,
            "ecac.retry_count": {
                "$in": list(range(MAX_AUTOMATIC_RETRIES))
            },
            "ecac.worker_id": None,
            "ecac.lease_expires_at": None,
        }
        update_pipeline = [
            {
                "$set": {
                    "status": "processing",
                    "ecac.retry_count": {
                        "$add": ["$ecac.retry_count", 1]
                    },
                    "ecac.claim_version": {
                        "$add": ["$ecac.claim_version", 1]
                    },
                    "ecac.worker_id": {"$literal": worker_id},
                    "ecac.lease_expires_at": _leaseExpiryExpression(
                        lease_seconds
                    ),
                    "ecac.attempt_started_at": "$$NOW",
                    "ecac.finished_at": None,
                }
            }
        ]
        try:
            document = self._collection.find_one_and_update(
                filter_document,
                update_pipeline,
                sort=[("_id", ASCENDING)],
                upsert=False,
                return_document=ReturnDocument.AFTER,
            )
        except (ConnectionFailure, WTimeoutError) as error:
            raise _mongoWriteOutcomeUnknown() from error
        if document is None:
            return None
        return _parseClaimDocument(document, worker_id=worker_id)

    def _claimPending(
        self,
        *,
        worker_id: str,
        lease_seconds: int,
    ) -> MongoTaskClaim | None:
        filter_document = {
            "status": "pending",
            "$expr": {
                "$and": [
                    _bsonTypeIs("$_id", "objectId"),
                    _bsonTypeIs("$status", "string"),
                    _bsonTypeIs("$title", "string"),
                    {"$ne": ["$title", ""]},
                    _bsonTypeIn("$task_id", ("string", "null")),
                    {
                        "$setEquals": [
                            {
                                "$map": {
                                    "input": {
                                        "$objectToArray": "$$ROOT"
                                    },
                                    "as": "field",
                                    "in": "$$field.k",
                                }
                            },
                            ["_id", "title", "task_id", "status"],
                        ]
                    },
                ]
            },
        }
        update_pipeline = [
            {
                "$set": {
                    "status": "processing",
                    "ecac": {
                        "schema_version": 2,
                        "claim_version": 1,
                        "retry_count": 0,
                        "worker_id": {"$literal": worker_id},
                        "lease_expires_at": _leaseExpiryExpression(
                            lease_seconds
                        ),
                        "attempt_started_at": "$$NOW",
                        "finished_at": None,
                        "error": None,
                        "platforms": _schemaV2InitialPlatforms(),
                    },
                }
            }
        ]
        try:
            document = self._collection.find_one_and_update(
                filter_document,
                update_pipeline,
                sort=[("_id", ASCENDING)],
                upsert=False,
                return_document=ReturnDocument.AFTER,
            )
        except (ConnectionFailure, WTimeoutError) as error:
            raise _mongoWriteOutcomeUnknown() from error
        if document is None:
            return None
        return _parseClaimDocument(document, worker_id=worker_id)

    def _claimResetPending(
        self,
        *,
        worker_id: str,
        lease_seconds: int,
    ) -> MongoTaskClaim | None:
        """认领由 terminal task 重置而来的 schema pending(Stage 6 冻结合同)。

        与 bare pending 严格分开两个 filter,防止一个宽松条件同时匹配
        字段残缺的中间态文档。重置 pending 的形状合同由 producer
        _retryFailedCas() 写入:
        status=pending + ecac{claim_version>0, retry_count=0, 无 worker/lease}。
        claim 时 claim_version = 旧值 + 1(新业务周期)。
        """
        filter_document = {
            "status": "pending",
            "$expr": {
                "$and": [
                    {"$eq": [{"$type": "$ecac"}, "object"]},
                    _bsonTypeIn("$ecac.claim_version", ("int", "long")),
                    {"$gt": ["$ecac.claim_version", 0]},
                    _bsonTypeIn("$ecac.retry_count", ("int", "long")),
                    {"$eq": ["$ecac.retry_count", 0]},
                    {"$eq": [{"$ifNull": ["$ecac.worker_id", None]}, None]},
                    {
                        "$eq": [
                            {"$ifNull": ["$ecac.lease_expires_at", None]},
                            None,
                        ]
                    },
                    {"$eq": [{"$ifNull": ["$ecac.result", None]}, None]},
                    {"$eq": [{"$ifNull": ["$ecac.finished_at", None]}, None]},
                ]
            },
        }
        # pipeline update 的 $set 嵌套对象按 dotted-path 合并(非整体替换),
        # 因此必须显式 $unset 掉重置文档带入的 result 与 V1 残留键,
        # 保证 claim 后 ecac 恰好是 9 键合同(与 _claimPending 产出一致)。
        update_pipeline = [
            {
                "$set": {
                    "status": "processing",
                    "ecac.schema_version": 2,
                    "ecac.claim_version": {
                        "$add": ["$ecac.claim_version", 1]
                    },
                    "ecac.retry_count": 0,
                    "ecac.worker_id": {"$literal": worker_id},
                    "ecac.lease_expires_at": _leaseExpiryExpression(
                        lease_seconds
                    ),
                    "ecac.attempt_started_at": "$$NOW",
                    "ecac.finished_at": None,
                    "ecac.error": None,
                    "ecac.platforms": _schemaV2InitialPlatforms(),
                }
            },
            {
                "$unset": [
                    "ecac.result",
                    "ecac.last_error",
                    "ecac.structure_validation_outcome",
                ]
            },
        ]
        try:
            document = self._collection.find_one_and_update(
                filter_document,
                update_pipeline,
                sort=[("_id", ASCENDING)],
                upsert=False,
                return_document=ReturnDocument.AFTER,
            )
        except (ConnectionFailure, WTimeoutError) as error:
            raise _mongoWriteOutcomeUnknown() from error
        if document is None:
            return None
        return _parseClaimDocument(document, worker_id=worker_id)

    def renewLease(
        self,
        claim: MongoTaskClaim,
        *,
        lease_seconds: int,
    ) -> None:
        try:
            result = self._collection.update_one(
                _ownershipFilter(claim),
                [
                    {
                        "$set": {
                            "ecac.lease_expires_at": _leaseExpiryExpression(
                                lease_seconds
                            )
                        }
                    }
                ],
            )
        except (ConnectionFailure, WTimeoutError) as error:
            raise _mongoWriteOutcomeUnknown() from error
        if result.matched_count != 1:
            raise ClaimFenceLost()

    def assertActiveFence(
        self,
        claim: MongoTaskClaim,
    ) -> None:
        document = self._collection.find_one(
            _ownershipFilter(claim),
            {"_id": 1},
        )
        if document is None:
            raise ClaimFenceLost()

    def setStrategyRefs(
        self,
        claim: MongoTaskClaim,
        *,
        strategy_refs: Mapping[str, StrategyRef],
    ) -> None:
        parsed_refs = _parseStrategyRefs(strategy_refs)
        filter_document = _ownershipFilter(claim)
        for platform in _SCHEMA_V2_PLATFORMS:
            filter_document[
                f"ecac.platforms.{platform}.strategy_id"
            ] = None
            filter_document[
                f"ecac.platforms.{platform}.strategy_version"
            ] = None
        update_pipeline = [
            {
                "$set": {
                    f"ecac.platforms.{platform}.{field}": value
                    for platform in _SCHEMA_V2_PLATFORMS
                    for field, value in (
                        (
                            "strategy_id",
                            {
                                "$literal": parsed_refs[
                                    platform
                                ].strategy_id
                            },
                        ),
                        (
                            "strategy_version",
                            {
                                "$literal": parsed_refs[
                                    platform
                                ].version
                            },
                        ),
                    )
                }
            }
        ]
        try:
            result = self._collection.update_one(
                filter_document,
                update_pipeline,
            )
        except (ConnectionFailure, WTimeoutError) as error:
            raise _mongoWriteOutcomeUnknown() from error
        if result.matched_count == 1:
            return

        try:
            document = self._collection.find_one(
                {"_id": claim.object_id}
            )
        except Exception as error:
            raise _mongoWriteOutcomeUnknown() from error
        if not _documentMatchesClaim(document, claim):
            raise ClaimFenceLost()

        populated_count = 0
        for platform in _SCHEMA_V2_PLATFORMS:
            state = _platformState(document, platform=platform)
            if state is None:
                raise _invalidTaskContract()
            strategy_id = state.get("strategy_id")
            strategy_version = state.get("strategy_version")
            if strategy_id is None and strategy_version is None:
                continue
            if (
                type(strategy_id) is not str
                or strategy_id == ""
                or type(strategy_version) is not str
                or strategy_version == ""
            ):
                raise _invalidTaskContract()
            populated_count += 1
            expected = parsed_refs[platform]
            if (
                strategy_id != expected.strategy_id
                or strategy_version != expected.version
            ):
                raise _invalidTaskContract()
        if populated_count == len(_SCHEMA_V2_PLATFORMS):
            return
        if populated_count != 0:
            raise _invalidTaskContract()
        raise ClaimFenceLost()

    def markPlatformSuccess(
        self,
        claim: MongoTaskClaim,
        *,
        platform: str,
    ) -> None:
        _requirePlatform(platform)
        update_pipeline = [
            {
                "$set": {
                    f"ecac.platforms.{platform}.status": "success",
                    f"ecac.platforms.{platform}.error": None,
                }
            }
        ]
        self._writePlatformOutcome(
            claim,
            platform=platform,
            status="success",
            error=None,
            update_pipeline=update_pipeline,
        )

    def markPlatformFailed(
        self,
        claim: MongoTaskClaim,
        *,
        platform: str,
        error: TaskError,
    ) -> None:
        _requirePlatform(platform)
        if type(error) is not TaskError:
            raise TypeError("error must be TaskError")
        update_pipeline = [
            {
                "$set": {
                    f"ecac.platforms.{platform}.status": "failed",
                    f"ecac.platforms.{platform}.error": {
                        "stage": {"$literal": error.stage},
                        "code": {"$literal": error.code},
                        "message": {"$literal": error.message},
                        "occurred_at": "$$NOW",
                    },
                }
            }
        ]
        self._writePlatformOutcome(
            claim,
            platform=platform,
            status="failed",
            error=error,
            update_pipeline=update_pipeline,
        )

    def _writePlatformOutcome(
        self,
        claim: MongoTaskClaim,
        *,
        platform: str,
        status: str,
        error: TaskError | None,
        update_pipeline: list[dict],
    ) -> None:
        filter_document = _ownershipFilter(claim)
        filter_document[
            f"ecac.platforms.{platform}.status"
        ] = {"$in": [None, "failed"]}
        filter_document[
            f"ecac.platforms.{platform}.strategy_id"
        ] = {"$type": "string"}
        filter_document[
            f"ecac.platforms.{platform}.strategy_version"
        ] = {"$type": "string"}
        try:
            result = self._collection.update_one(
                filter_document,
                update_pipeline,
            )
        except (ConnectionFailure, WTimeoutError):
            result = None
        if result is not None:
            if result.matched_count != 1:
                raise ClaimFenceLost()
            return

        try:
            document = self._collection.find_one(
                {"_id": claim.object_id}
            )
        except Exception as read_error:
            raise _mongoWriteOutcomeUnknown() from read_error
        state = _platformState(document, platform=platform)
        if _platformTargetReached(
            state,
            status=status,
            error=error,
        ):
            return
        if (
            not _documentMatchesClaim(document, claim)
            or not _platformStillWritable(state)
        ):
            raise _mongoWriteOutcomeUnknown()

        try:
            retry_result = self._collection.update_one(
                filter_document,
                update_pipeline,
            )
        except (ConnectionFailure, WTimeoutError) as write_error:
            raise _mongoWriteOutcomeUnknown() from write_error
        if retry_result.matched_count != 1:
            raise _mongoWriteOutcomeUnknown()

    def markRetry(
        self,
        claim: MongoTaskClaim,
    ) -> None:
        if (
            type(claim.retry_count) is not int
            or claim.retry_count < 0
            or claim.retry_count >= MAX_AUTOMATIC_RETRIES
        ):
            raise ClaimFenceLost()
        filter_document = _ownershipFilter(claim)
        filter_document["ecac.retry_count"] = claim.retry_count
        for platform in _SCHEMA_V2_PLATFORMS:
            filter_document[
                f"ecac.platforms.{platform}.status"
            ] = {"$in": ["success", "failed"]}
        filter_document["$or"] = [
            {f"ecac.platforms.{platform}.status": "failed"}
            for platform in _SCHEMA_V2_PLATFORMS
        ]
        update_pipeline = [
            {
                "$set": {
                    "status": "retry",
                    "ecac.worker_id": None,
                    "ecac.lease_expires_at": None,
                    "ecac.finished_at": None,
                }
            }
        ]
        try:
            result = self._collection.update_one(
                filter_document,
                update_pipeline,
            )
        except (ConnectionFailure, WTimeoutError) as error:
            raise _mongoWriteOutcomeUnknown() from error
        if result.matched_count != 1:
            raise ClaimFenceLost()

    def recoverExpired(
        self,
        *,
        limit: int,
    ) -> int:
        if limit <= 0:
            return 0
        all_platforms_success = {
            "$and": [
                {
                    "$eq": [
                        f"$ecac.platforms.{platform}.status",
                        "success",
                    ]
                }
                for platform in _SCHEMA_V2_PLATFORMS
            ]
        }
        recovered_status = {
            "$cond": [
                all_platforms_success,
                "success",
                {
                    "$cond": [
                        {
                            "$lt": [
                                "$ecac.retry_count",
                                MAX_AUTOMATIC_RETRIES,
                            ]
                        },
                        "retry",
                        "failed",
                    ]
                },
            ]
        }
        recovered_count = 0
        for _ in range(limit):
            try:
                document = self._collection.find_one_and_update(
                    {
                        "status": "processing",
                        "ecac.schema_version": 2,
                        "ecac.retry_count": {
                            "$in": list(
                                range(_LEGACY_MAX_RETRY_COUNT + 1)
                            )
                        },
                        "$expr": {
                            "$and": [
                                _bsonTypeIs("$status", "string"),
                                _bsonTypeIs("$ecac", "object"),
                                _bsonTypeIn(
                                    "$ecac.schema_version",
                                    ("int", "long"),
                                ),
                                _bsonTypeIs(
                                    "$ecac.lease_expires_at",
                                    "date",
                                ),
                                {
                                    "$lte": [
                                        "$ecac.lease_expires_at",
                                        "$$NOW",
                                    ]
                                },
                            ]
                        },
                    },
                    [
                        {
                            "$set": {
                                "status": recovered_status,
                                "ecac.worker_id": None,
                                "ecac.lease_expires_at": None,
                                "ecac.finished_at": {
                                    "$cond": [
                                        {
                                            "$eq": [
                                                recovered_status,
                                                "retry",
                                            ]
                                        },
                                        None,
                                        "$$NOW",
                                    ]
                                },
                                "ecac.error": {
                                    "$cond": [
                                        {
                                            "$and": [
                                                {
                                                    "$eq": [
                                                        recovered_status,
                                                        "failed",
                                                    ]
                                                },
                                                {
                                                    "$eq": [
                                                        {
                                                            "$type": (
                                                                "$ecac.error"
                                                            )
                                                        },
                                                        "null",
                                                    ]
                                                },
                                            ]
                                        },
                                        {
                                            "stage": {
                                                "$literal": "publishing"
                                            },
                                            "code": {
                                                "$literal": (
                                                    "platform_retries_"
                                                    "exhausted"
                                                )
                                            },
                                            "message": {
                                                "$literal": (
                                                    "Platform retries "
                                                    "exhausted"
                                                )
                                            },
                                            "occurred_at": "$$NOW",
                                        },
                                        "$ecac.error",
                                    ]
                                },
                                "ecac.result": {
                                    "$cond": [
                                        {
                                            "$eq": [
                                                recovered_status,
                                                "success",
                                            ]
                                        },
                                        {
                                            "release_dir": {
                                                "$concat": [
                                                    "releases/",
                                                    "$title",
                                                ]
                                            }
                                        },
                                        "$$REMOVE",
                                    ]
                                },
                            }
                        }
                    ],
                    sort=[("_id", ASCENDING)],
                    return_document=ReturnDocument.AFTER,
                    upsert=False,
                )
            except (ConnectionFailure, WTimeoutError) as error:
                raise _mongoWriteOutcomeUnknown() from error
            if document is None:
                break
            recovered_count += 1
        return recovered_count

    def markSuccess(
        self,
        claim: MongoTaskClaim,
        *,
        release_dir: str,
    ) -> None:
        expected_release_dir = f"releases/{claim.title}"
        if (
            type(release_dir) is not str
            or release_dir != expected_release_dir
        ):
            raise ValueError("release_dir must match the claimed title")
        filter_document = _ownershipFilter(claim)
        for platform in _SCHEMA_V2_PLATFORMS:
            filter_document[
                f"ecac.platforms.{platform}.status"
            ] = "success"
        try:
            result = self._collection.update_one(
                filter_document,
                [
                    {
                        "$set": {
                            "status": "success",
                            "ecac.worker_id": None,
                            "ecac.lease_expires_at": None,
                            "ecac.finished_at": "$$NOW",
                            "ecac.error": None,
                            "ecac.result": {
                                "release_dir": {
                                    "$literal": release_dir
                                }
                            },
                        }
                    }
                ],
            )
        except (ConnectionFailure, WTimeoutError) as error:
            raise _mongoWriteOutcomeUnknown() from error
        if result.matched_count != 1:
            raise ClaimFenceLost()

    def markFailed(
        self,
        claim: MongoTaskClaim,
        *,
        error: TaskError,
        validation_outcome: ValidationOutcome | None,
    ) -> None:
        try:
            result = self._collection.update_one(
                _ownershipFilter(claim),
                [
                    {
                        "$set": {
                            "status": "failed",
                            "ecac.worker_id": None,
                            "ecac.lease_expires_at": None,
                            "ecac.finished_at": "$$NOW",
                            "ecac.error": {
                                "stage": {"$literal": error.stage},
                                "code": {"$literal": error.code},
                                "message": {"$literal": error.message},
                                "occurred_at": "$$NOW",
                            },
                        }
                    }
                ],
            )
        except (ConnectionFailure, WTimeoutError) as write_error:
            raise _mongoWriteOutcomeUnknown() from write_error
        if result.matched_count != 1:
            raise ClaimFenceLost()

    def _retryFailedCas(
        self,
        object_id: ObjectId,
    ) -> bool:
        if type(object_id) is not ObjectId:
            raise TypeError("object_id must be ObjectId")
        try:
            result = self._collection.update_one(
                {
                    "_id": object_id,
                    "status": "failed",
                    "$expr": {
                        "$and": [
                            _bsonTypeIs("$status", "string"),
                            _bsonTypeIs("$ecac", "object"),
                            _bsonTypeIn(
                                "$ecac.schema_version",
                                ("int", "long"),
                            ),
                            {
                                "$eq": [
                                    "$ecac.schema_version",
                                    1,
                                ]
                            },
                            _bsonTypeIn(
                                "$ecac.claim_version",
                                ("int", "long"),
                            ),
                            {
                                "$gte": [
                                    "$ecac.claim_version",
                                    1,
                                ]
                            },
                            _bsonTypeIs(
                                "$ecac.worker_id",
                                "null",
                            ),
                            _bsonTypeIs(
                                "$ecac.lease_expires_at",
                                "null",
                            ),
                            _bsonTypeIs(
                                "$ecac.result",
                                "null",
                            ),
                            _bsonTypeIs(
                                "$ecac.last_error",
                                "object",
                            ),
                            _bsonTypeIs(
                                "$ecac.last_error.code",
                                "string",
                            ),
                            {
                                "$in": [
                                    "$ecac.last_error.code",
                                    _RETRYABLE_ERROR_CODES,
                                ]
                            },
                        ]
                    },
                },
                [
                    {
                        "$set": {
                            "status": "pending",
                            "ecac.retry_count": 0,
                            "ecac.worker_id": None,
                            "ecac.lease_expires_at": None,
                            "ecac.finished_at": None,
                            "ecac.structure_validation_outcome": None,
                            "ecac.last_error": None,
                            "ecac.result": None,
                        }
                    }
                ],
            )
        except (ConnectionFailure, WTimeoutError) as error:
            raise _mongoWriteOutcomeUnknown() from error
        return result.matched_count == 1
