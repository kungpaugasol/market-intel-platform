from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class EntityType(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ENTITY_TYPE_UNSPECIFIED: _ClassVar[EntityType]
    ENTITY_TYPE_EQUITY: _ClassVar[EntityType]
    ENTITY_TYPE_CRYPTO: _ClassVar[EntityType]
    ENTITY_TYPE_FX: _ClassVar[EntityType]
    ENTITY_TYPE_INDEX: _ClassVar[EntityType]
    ENTITY_TYPE_FUTURE: _ClassVar[EntityType]

class EventType(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    EVENT_TYPE_UNSPECIFIED: _ClassVar[EventType]
    EVENT_TYPE_TRADE: _ClassVar[EventType]
    EVENT_TYPE_QUOTE: _ClassVar[EventType]
    EVENT_TYPE_BAR: _ClassVar[EventType]

class EventSide(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    EVENT_SIDE_UNSPECIFIED: _ClassVar[EventSide]
    EVENT_SIDE_BUY: _ClassVar[EventSide]
    EVENT_SIDE_SELL: _ClassVar[EventSide]
ENTITY_TYPE_UNSPECIFIED: EntityType
ENTITY_TYPE_EQUITY: EntityType
ENTITY_TYPE_CRYPTO: EntityType
ENTITY_TYPE_FX: EntityType
ENTITY_TYPE_INDEX: EntityType
ENTITY_TYPE_FUTURE: EntityType
EVENT_TYPE_UNSPECIFIED: EventType
EVENT_TYPE_TRADE: EventType
EVENT_TYPE_QUOTE: EventType
EVENT_TYPE_BAR: EventType
EVENT_SIDE_UNSPECIFIED: EventSide
EVENT_SIDE_BUY: EventSide
EVENT_SIDE_SELL: EventSide

class Trade(_message.Message):
    __slots__ = ("price", "quantity", "side", "trade_seq")
    PRICE_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_FIELD_NUMBER: _ClassVar[int]
    SIDE_FIELD_NUMBER: _ClassVar[int]
    TRADE_SEQ_FIELD_NUMBER: _ClassVar[int]
    price: float
    quantity: int
    side: EventSide
    trade_seq: int
    def __init__(self, price: _Optional[float] = ..., quantity: _Optional[int] = ..., side: _Optional[_Union[EventSide, str]] = ..., trade_seq: _Optional[int] = ...) -> None: ...

class Quote(_message.Message):
    __slots__ = ("bid_price", "ask_price", "bid_quantity", "ask_quantity")
    BID_PRICE_FIELD_NUMBER: _ClassVar[int]
    ASK_PRICE_FIELD_NUMBER: _ClassVar[int]
    BID_QUANTITY_FIELD_NUMBER: _ClassVar[int]
    ASK_QUANTITY_FIELD_NUMBER: _ClassVar[int]
    bid_price: float
    ask_price: float
    bid_quantity: int
    ask_quantity: int
    def __init__(self, bid_price: _Optional[float] = ..., ask_price: _Optional[float] = ..., bid_quantity: _Optional[int] = ..., ask_quantity: _Optional[int] = ...) -> None: ...

class Bar(_message.Message):
    __slots__ = ("interval", "bar_start_ts_us", "open", "high", "low", "close", "volume")
    INTERVAL_FIELD_NUMBER: _ClassVar[int]
    BAR_START_TS_US_FIELD_NUMBER: _ClassVar[int]
    OPEN_FIELD_NUMBER: _ClassVar[int]
    HIGH_FIELD_NUMBER: _ClassVar[int]
    LOW_FIELD_NUMBER: _ClassVar[int]
    CLOSE_FIELD_NUMBER: _ClassVar[int]
    VOLUME_FIELD_NUMBER: _ClassVar[int]
    interval: str
    bar_start_ts_us: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    def __init__(self, interval: _Optional[str] = ..., bar_start_ts_us: _Optional[int] = ..., open: _Optional[float] = ..., high: _Optional[float] = ..., low: _Optional[float] = ..., close: _Optional[float] = ..., volume: _Optional[float] = ...) -> None: ...

class MarketEvent(_message.Message):
    __slots__ = ("event_id", "entity_id", "entity_type", "event_type", "event_ts_us", "ingest_ts_us", "seq", "source", "schema_version", "trade", "quote", "bar")
    EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    ENTITY_ID_FIELD_NUMBER: _ClassVar[int]
    ENTITY_TYPE_FIELD_NUMBER: _ClassVar[int]
    EVENT_TYPE_FIELD_NUMBER: _ClassVar[int]
    EVENT_TS_US_FIELD_NUMBER: _ClassVar[int]
    INGEST_TS_US_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    SCHEMA_VERSION_FIELD_NUMBER: _ClassVar[int]
    TRADE_FIELD_NUMBER: _ClassVar[int]
    QUOTE_FIELD_NUMBER: _ClassVar[int]
    BAR_FIELD_NUMBER: _ClassVar[int]
    event_id: str
    entity_id: str
    entity_type: EntityType
    event_type: EventType
    event_ts_us: int
    ingest_ts_us: int
    seq: int
    source: str
    schema_version: str
    trade: Trade
    quote: Quote
    bar: Bar
    def __init__(self, event_id: _Optional[str] = ..., entity_id: _Optional[str] = ..., entity_type: _Optional[_Union[EntityType, str]] = ..., event_type: _Optional[_Union[EventType, str]] = ..., event_ts_us: _Optional[int] = ..., ingest_ts_us: _Optional[int] = ..., seq: _Optional[int] = ..., source: _Optional[str] = ..., schema_version: _Optional[str] = ..., trade: _Optional[_Union[Trade, _Mapping]] = ..., quote: _Optional[_Union[Quote, _Mapping]] = ..., bar: _Optional[_Union[Bar, _Mapping]] = ...) -> None: ...

class SignalEvent(_message.Message):
    __slots__ = ("signal_id", "entity_id", "signal_type", "value", "confidence", "window_start_ts_us", "window_end_ts_us", "computed_ts_us", "model_version", "upstream_event_ids", "schema_version", "metadata", "watermark_us")
    class MetadataEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    SIGNAL_ID_FIELD_NUMBER: _ClassVar[int]
    ENTITY_ID_FIELD_NUMBER: _ClassVar[int]
    SIGNAL_TYPE_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    CONFIDENCE_FIELD_NUMBER: _ClassVar[int]
    WINDOW_START_TS_US_FIELD_NUMBER: _ClassVar[int]
    WINDOW_END_TS_US_FIELD_NUMBER: _ClassVar[int]
    COMPUTED_TS_US_FIELD_NUMBER: _ClassVar[int]
    MODEL_VERSION_FIELD_NUMBER: _ClassVar[int]
    UPSTREAM_EVENT_IDS_FIELD_NUMBER: _ClassVar[int]
    SCHEMA_VERSION_FIELD_NUMBER: _ClassVar[int]
    METADATA_FIELD_NUMBER: _ClassVar[int]
    WATERMARK_US_FIELD_NUMBER: _ClassVar[int]
    signal_id: str
    entity_id: str
    signal_type: str
    value: float
    confidence: float
    window_start_ts_us: int
    window_end_ts_us: int
    computed_ts_us: int
    model_version: str
    upstream_event_ids: _containers.RepeatedScalarFieldContainer[str]
    schema_version: str
    metadata: _containers.ScalarMap[str, str]
    watermark_us: int
    def __init__(self, signal_id: _Optional[str] = ..., entity_id: _Optional[str] = ..., signal_type: _Optional[str] = ..., value: _Optional[float] = ..., confidence: _Optional[float] = ..., window_start_ts_us: _Optional[int] = ..., window_end_ts_us: _Optional[int] = ..., computed_ts_us: _Optional[int] = ..., model_version: _Optional[str] = ..., upstream_event_ids: _Optional[_Iterable[str]] = ..., schema_version: _Optional[str] = ..., metadata: _Optional[_Mapping[str, str]] = ..., watermark_us: _Optional[int] = ...) -> None: ...

class OpportunityEvent(_message.Message):
    __slots__ = ("opportunity_id", "subject", "ranking_score", "horizon", "signal_ids", "rationale", "computed_ts_us", "model_version", "schema_version", "strategy", "metadata", "window_start_ts_us", "window_end_ts_us", "watermark_us")
    class MetadataEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    OPPORTUNITY_ID_FIELD_NUMBER: _ClassVar[int]
    SUBJECT_FIELD_NUMBER: _ClassVar[int]
    RANKING_SCORE_FIELD_NUMBER: _ClassVar[int]
    HORIZON_FIELD_NUMBER: _ClassVar[int]
    SIGNAL_IDS_FIELD_NUMBER: _ClassVar[int]
    RATIONALE_FIELD_NUMBER: _ClassVar[int]
    COMPUTED_TS_US_FIELD_NUMBER: _ClassVar[int]
    MODEL_VERSION_FIELD_NUMBER: _ClassVar[int]
    SCHEMA_VERSION_FIELD_NUMBER: _ClassVar[int]
    STRATEGY_FIELD_NUMBER: _ClassVar[int]
    METADATA_FIELD_NUMBER: _ClassVar[int]
    WINDOW_START_TS_US_FIELD_NUMBER: _ClassVar[int]
    WINDOW_END_TS_US_FIELD_NUMBER: _ClassVar[int]
    WATERMARK_US_FIELD_NUMBER: _ClassVar[int]
    opportunity_id: str
    subject: str
    ranking_score: float
    horizon: str
    signal_ids: _containers.RepeatedScalarFieldContainer[str]
    rationale: str
    computed_ts_us: int
    model_version: str
    schema_version: str
    strategy: str
    metadata: _containers.ScalarMap[str, str]
    window_start_ts_us: int
    window_end_ts_us: int
    watermark_us: int
    def __init__(self, opportunity_id: _Optional[str] = ..., subject: _Optional[str] = ..., ranking_score: _Optional[float] = ..., horizon: _Optional[str] = ..., signal_ids: _Optional[_Iterable[str]] = ..., rationale: _Optional[str] = ..., computed_ts_us: _Optional[int] = ..., model_version: _Optional[str] = ..., schema_version: _Optional[str] = ..., strategy: _Optional[str] = ..., metadata: _Optional[_Mapping[str, str]] = ..., window_start_ts_us: _Optional[int] = ..., window_end_ts_us: _Optional[int] = ..., watermark_us: _Optional[int] = ...) -> None: ...

class BatchRecord(_message.Message):
    __slots__ = ("event_id", "entity_id", "entity_type", "event_type", "event_ts_us", "ingest_ts_us", "seq", "source", "schema_version", "batch_id", "run_id", "trade", "quote", "bar")
    EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    ENTITY_ID_FIELD_NUMBER: _ClassVar[int]
    ENTITY_TYPE_FIELD_NUMBER: _ClassVar[int]
    EVENT_TYPE_FIELD_NUMBER: _ClassVar[int]
    EVENT_TS_US_FIELD_NUMBER: _ClassVar[int]
    INGEST_TS_US_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    SCHEMA_VERSION_FIELD_NUMBER: _ClassVar[int]
    BATCH_ID_FIELD_NUMBER: _ClassVar[int]
    RUN_ID_FIELD_NUMBER: _ClassVar[int]
    TRADE_FIELD_NUMBER: _ClassVar[int]
    QUOTE_FIELD_NUMBER: _ClassVar[int]
    BAR_FIELD_NUMBER: _ClassVar[int]
    event_id: str
    entity_id: str
    entity_type: EntityType
    event_type: EventType
    event_ts_us: int
    ingest_ts_us: int
    seq: int
    source: str
    schema_version: str
    batch_id: str
    run_id: str
    trade: Trade
    quote: Quote
    bar: Bar
    def __init__(self, event_id: _Optional[str] = ..., entity_id: _Optional[str] = ..., entity_type: _Optional[_Union[EntityType, str]] = ..., event_type: _Optional[_Union[EventType, str]] = ..., event_ts_us: _Optional[int] = ..., ingest_ts_us: _Optional[int] = ..., seq: _Optional[int] = ..., source: _Optional[str] = ..., schema_version: _Optional[str] = ..., batch_id: _Optional[str] = ..., run_id: _Optional[str] = ..., trade: _Optional[_Union[Trade, _Mapping]] = ..., quote: _Optional[_Union[Quote, _Mapping]] = ..., bar: _Optional[_Union[Bar, _Mapping]] = ...) -> None: ...
