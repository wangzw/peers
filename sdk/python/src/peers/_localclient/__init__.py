"""Selecting, opening and checking the connection to the Broker.

This is the Python form of Go's ``localclient``: it selects the account's
Broker, checks the answering account on every socket before a byte is written,
exchanges ``Hello`` and classifies every failure into one sentence.
"""

from ._connection import PROTOCOL_VERSION, Kind, Target
from ._connector import (
    BrokerUnavailableError,
    Conn,
    Connector,
    HelloResult,
    UnavailablePhase,
)

__all__ = [
    "PROTOCOL_VERSION",
    "BrokerUnavailableError",
    "Conn",
    "Connector",
    "HelloResult",
    "Kind",
    "Target",
    "UnavailablePhase",
]
