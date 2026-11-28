"""Domain-level adapter errors."""


class CapabilityNotSupportedError(NotImplementedError):
    """Raised when an adapter cannot provide a requested capability."""


class BrokerAdapterError(RuntimeError):
    """Raised for normalized broker adapter failures."""
