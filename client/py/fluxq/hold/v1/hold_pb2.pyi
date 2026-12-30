import datetime

from google.protobuf import struct_pb2 as _struct_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class DecideRequest(_message.Message):
    __slots__ = ("now", "held", "offers", "accounts")
    NOW_FIELD_NUMBER: _ClassVar[int]
    HELD_FIELD_NUMBER: _ClassVar[int]
    OFFERS_FIELD_NUMBER: _ClassVar[int]
    ACCOUNTS_FIELD_NUMBER: _ClassVar[int]
    now: _timestamp_pb2.Timestamp
    held: _containers.RepeatedCompositeFieldContainer[Held]
    offers: _containers.RepeatedCompositeFieldContainer[Offer]
    accounts: _containers.RepeatedCompositeFieldContainer[Account]
    def __init__(self, now: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., held: _Optional[_Iterable[_Union[Held, _Mapping]]] = ..., offers: _Optional[_Iterable[_Union[Offer, _Mapping]]] = ..., accounts: _Optional[_Iterable[_Union[Account, _Mapping]]] = ...) -> None: ...

class Held(_message.Message):
    __slots__ = ("job", "user", "submitted", "nodes", "expected_run_s", "terms", "attempts")
    JOB_FIELD_NUMBER: _ClassVar[int]
    USER_FIELD_NUMBER: _ClassVar[int]
    SUBMITTED_FIELD_NUMBER: _ClassVar[int]
    NODES_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_RUN_S_FIELD_NUMBER: _ClassVar[int]
    TERMS_FIELD_NUMBER: _ClassVar[int]
    ATTEMPTS_FIELD_NUMBER: _ClassVar[int]
    job: str
    user: str
    submitted: _timestamp_pb2.Timestamp
    nodes: int
    expected_run_s: int
    terms: Terms
    attempts: int
    def __init__(self, job: _Optional[str] = ..., user: _Optional[str] = ..., submitted: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., nodes: _Optional[int] = ..., expected_run_s: _Optional[int] = ..., terms: _Optional[_Union[Terms, _Mapping]] = ..., attempts: _Optional[int] = ...) -> None: ...

class Terms(_message.Message):
    __slots__ = ("limits", "weights", "extras")
    class LimitsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: float
        def __init__(self, key: _Optional[str] = ..., value: _Optional[float] = ...) -> None: ...
    class WeightsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: float
        def __init__(self, key: _Optional[str] = ..., value: _Optional[float] = ...) -> None: ...
    class ExtrasEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: _struct_pb2.Struct
        def __init__(self, key: _Optional[str] = ..., value: _Optional[_Union[_struct_pb2.Struct, _Mapping]] = ...) -> None: ...
    LIMITS_FIELD_NUMBER: _ClassVar[int]
    WEIGHTS_FIELD_NUMBER: _ClassVar[int]
    EXTRAS_FIELD_NUMBER: _ClassVar[int]
    limits: _containers.ScalarMap[str, float]
    weights: _containers.ScalarMap[str, float]
    extras: _containers.MessageMap[str, _struct_pb2.Struct]
    def __init__(self, limits: _Optional[_Mapping[str, float]] = ..., weights: _Optional[_Mapping[str, float]] = ..., extras: _Optional[_Mapping[str, _struct_pb2.Struct]] = ...) -> None: ...

class Offer(_message.Message):
    __slots__ = ("job", "site", "metrics", "free_now", "free_nodes", "owned")
    class MetricsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: float
        def __init__(self, key: _Optional[str] = ..., value: _Optional[float] = ...) -> None: ...
    JOB_FIELD_NUMBER: _ClassVar[int]
    SITE_FIELD_NUMBER: _ClassVar[int]
    METRICS_FIELD_NUMBER: _ClassVar[int]
    FREE_NOW_FIELD_NUMBER: _ClassVar[int]
    FREE_NODES_FIELD_NUMBER: _ClassVar[int]
    OWNED_FIELD_NUMBER: _ClassVar[int]
    job: str
    site: str
    metrics: _containers.ScalarMap[str, float]
    free_now: bool
    free_nodes: int
    owned: bool
    def __init__(self, job: _Optional[str] = ..., site: _Optional[str] = ..., metrics: _Optional[_Mapping[str, float]] = ..., free_now: _Optional[bool] = ..., free_nodes: _Optional[int] = ..., owned: _Optional[bool] = ...) -> None: ...

class Account(_message.Message):
    __slots__ = ("user", "remaining")
    USER_FIELD_NUMBER: _ClassVar[int]
    REMAINING_FIELD_NUMBER: _ClassVar[int]
    user: str
    remaining: float
    def __init__(self, user: _Optional[str] = ..., remaining: _Optional[float] = ...) -> None: ...

class DecideResponse(_message.Message):
    __slots__ = ("releases", "kept", "in_order")
    RELEASES_FIELD_NUMBER: _ClassVar[int]
    KEPT_FIELD_NUMBER: _ClassVar[int]
    IN_ORDER_FIELD_NUMBER: _ClassVar[int]
    releases: _containers.RepeatedCompositeFieldContainer[Release]
    kept: _containers.RepeatedCompositeFieldContainer[Kept]
    in_order: bool
    def __init__(self, releases: _Optional[_Iterable[_Union[Release, _Mapping]]] = ..., kept: _Optional[_Iterable[_Union[Kept, _Mapping]]] = ..., in_order: _Optional[bool] = ...) -> None: ...

class Release(_message.Message):
    __slots__ = ("job", "sites", "charge", "reason", "contested_with")
    JOB_FIELD_NUMBER: _ClassVar[int]
    SITES_FIELD_NUMBER: _ClassVar[int]
    CHARGE_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    CONTESTED_WITH_FIELD_NUMBER: _ClassVar[int]
    job: str
    sites: _containers.RepeatedScalarFieldContainer[str]
    charge: float
    reason: str
    contested_with: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, job: _Optional[str] = ..., sites: _Optional[_Iterable[str]] = ..., charge: _Optional[float] = ..., reason: _Optional[str] = ..., contested_with: _Optional[_Iterable[str]] = ...) -> None: ...

class Kept(_message.Message):
    __slots__ = ("job", "reason")
    JOB_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    job: str
    reason: str
    def __init__(self, job: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...
