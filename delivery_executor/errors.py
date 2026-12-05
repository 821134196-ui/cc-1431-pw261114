"""Exception hierarchy for the delivery executor."""

from __future__ import annotations


class ExecutorError(Exception):
    """Base class for all expected executor failures."""


class IdentityError(ExecutorError):
    """An environment identity is missing, unknown or inconsistent."""


class EnvironmentScopeMismatch(ExecutorError):
    """A step / receipt / backup is bound to a different environment.

    This is the central safety error: compensation or ledger posting that
    would cross from one environment's account into the other's is refused.
    """

    def __init__(self, expected: str, actual: str, *, where: str = ""):
        self.expected = expected
        self.actual = actual
        self.where = where
        detail = f"environment scope mismatch: expected={expected!r} actual={actual!r}"
        if where:
            detail += f" at {where}"
        super().__init__(detail)


class BackupIntegrityError(ExecutorError):
    """A backup bundle failed checksum / signature / identity verification."""


class UnknownOperationError(ExecutorError):
    """A receipt references an operation that does not exist in the ledger."""


class UnknownStepError(ExecutorError):
    """A receipt references a step that does not exist."""


class StepExecutionError(ExecutorError):
    """A resource action failed after retries."""

    def __init__(self, message: str, *, attempts: int = 0, retryable: bool = True):
        super().__init__(message)
        self.attempts = attempts
        self.retryable = retryable


class ScopeViolation(ExecutorError):
    """The independent resource-state audit found an out-of-scope mutation."""


class SimulatedCrash(Exception):
    """Raised by the crash hook inside in-process scenario/tests.

    The CLI crash path uses ``os._exit(77)`` instead so all worker threads
    die the way a real process crash would; :class:`SimulatedCrash` is the
    in-process equivalent used by the unit tests.
    """

    def __init__(self, point: str, step_id: str | None = None):
        self.point = point
        self.step_id = step_id
        super().__init__(f"simulated crash at {point} (step={step_id})")
