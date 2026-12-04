"""OTLP/HTTP protobuf export and the loopback log receiver.

Traces go to Sentinel's ``/v1/traces``. Completeness goes to ``/v1/logs``.
Verdict, EventFilter, and DecideResponse come back to the receiver on ``127.0.0.1``.
"""

from sentinel_probe_sdk.otlp.epoch_state import save_sealed_epoch, take_sealed_epoch
from sentinel_probe_sdk.otlp.errors import (
    DecideNotDialed,
    DecisionTimeout,
    ExportError,
    LogReceiverClosed,
    RejectedLog,
    UnspecifiedDecisionAction,
    UnsupportedEncoding,
)
from sentinel_probe_sdk.otlp.export import (
    OtlpClient,
    OtlpSpanProcessor,
    producer_completeness_signal,
)
from sentinel_probe_sdk.otlp.receiver import LogReceiver

__all__ = [
    "DecideNotDialed",
    "DecisionTimeout",
    "ExportError",
    "LogReceiver",
    "LogReceiverClosed",
    "OtlpClient",
    "OtlpSpanProcessor",
    "RejectedLog",
    "UnspecifiedDecisionAction",
    "UnsupportedEncoding",
    "producer_completeness_signal",
    "save_sealed_epoch",
    "take_sealed_epoch",
]
