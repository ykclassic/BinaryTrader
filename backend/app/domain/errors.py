"""Domain-level adapter errors with normalized provider context."""
from app.domain.models import BrokerError


class CapabilityNotSupportedError(NotImplementedError):
    """Raised when an adapter cannot provide a requested capability."""


class BrokerAdapterError(RuntimeError):
    """Raised for normalized broker adapter failures."""

    def __init__(self, error: BrokerError) -> None:
        super().__init__(error.message)
        self.error = error
