"""Python client for PulseMQ. Standard library only, Python 3.10 or newer."""

from .client import (
    Client,
    Consumer,
    Message,
    Permanent,
    Placement,
    Producer,
    PulseMQError,
    Record,
    StaleDelivery,
)

__all__ = [
    "Client",
    "Consumer",
    "Message",
    "Permanent",
    "Placement",
    "Producer",
    "PulseMQError",
    "Record",
    "StaleDelivery",
]
__version__ = "0.1.0"
