"""Error types shared by the web service and the volume-store service.

A store failure never mutates any volume: every error raised here happens
before (or instead of) the single atomic move inside the store lock.
"""
from __future__ import annotations


class StoreError(Exception):
    """Base class for every store-level failure."""

    code = "STORE_ERROR"
    http_status = 400

    def __init__(self, code: str | None = None, http_status: int | None = None,
                 detail: str | None = None) -> None:
        if code is not None:
            self.code = code
        if http_status is not None:
            self.http_status = http_status
        super().__init__(detail or self.code)


class ValidationError(StoreError):
    code = "VALIDATION_ERROR"
    http_status = 400


class SameVolume(ValidationError):
    code = "SAME_VOLUME"


class VolumeOutOfRange(ValidationError):
    code = "VOLUME_OUT_OF_RANGE"


class ShardUnknown(ValidationError):
    code = "SHARD_UNKNOWN"


class ShardNotOnSource(StoreError):
    code = "SHARD_NOT_ON_SOURCE"


class ShardAlreadyAtDestination(StoreError):
    code = "SHARD_ALREADY_AT_DESTINATION"


class SnapshotInvalid(StoreError):
    """A snapshot pushed to a store fails the placement/conservation checks."""

    code = "SNAPSHOT_INVALID"
    http_status = 409


class StoreUnavailable(StoreError):
    """The remote store process cannot be reached (connection refused, timeout)."""

    code = "STORE_UNAVAILABLE"
    http_status = 502


class StoreSwitching(StoreError):
    """Raised while an online cutover holds the service lock.

    The request itself is valid; callers (the load tester in particular) are
    expected to retry and observe the same request semantics afterwards.
    """

    code = "STORE_SWITCHING"
    http_status = 503


class IdempotencyConflict(StoreError):
    """The same idempotency key was reused with different parameters."""

    code = "IDEMPOTENCY_CONFLICT"
    http_status = 409


# Mapping used by the HTTP store client so error codes travel end to end.
_BY_CODE = {
    "SAME_VOLUME": SameVolume,
    "VOLUME_OUT_OF_RANGE": VolumeOutOfRange,
    "SHARD_UNKNOWN": ShardUnknown,
    "SHARD_NOT_ON_SOURCE": ShardNotOnSource,
    "SHARD_ALREADY_AT_DESTINATION": ShardAlreadyAtDestination,
    "SNAPSHOT_INVALID": SnapshotInvalid,
    "STORE_UNAVAILABLE": StoreUnavailable,
    "IDEMPOTENCY_CONFLICT": IdempotencyConflict,
}


def from_code(code: str, detail: str | None = None) -> StoreError:
    cls = _BY_CODE.get(code, StoreError)
    return cls(detail=detail)
