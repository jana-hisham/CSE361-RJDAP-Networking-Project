"""Adaptive dispatch timeouts. All public durations are in milliseconds."""

from math import isfinite, ldexp


class AdaptiveTimeout:
    """Estimate network RTT and worker compute time from first-attempt results."""

    MIN_MS = 100.0
    MAX_MS = 2000.0
    ALPHA = 1 / 8
    BETA = 1 / 4

    def __init__(self, initial_ms: float = 200.0) -> None:
        if not isfinite(initial_ms) or initial_ms <= 0:
            raise ValueError("Initial timeout must be finite and positive")
        self.initial_ms = initial_ms
        self.srtt: float | None = None
        self.rttvar = 0.0
        self.c_est: float | None = None

    def observe(self, *, attempt: int, elapsed_ms: float, compute_ms: float) -> None:
        """Use dispatch-to-result elapsed time and the worker's measured compute time."""
        if attempt < 1:
            raise ValueError("Attempt must be positive")
        if attempt != 1:
            return
        if not (isfinite(elapsed_ms) and isfinite(compute_ms)
                and 0 <= compute_ms <= elapsed_ms):
            raise ValueError("Expected finite durations with 0 <= compute <= elapsed")

        sample = elapsed_ms - compute_ms
        if self.srtt is None:
            self.srtt = sample
            self.rttvar = sample / 2
            self.c_est = compute_ms
            return

        self.rttvar += self.BETA * (abs(self.srtt - sample) - self.rttvar)
        self.srtt += self.ALPHA * (sample - self.srtt)
        self.c_est += self.ALPHA * (compute_ms - self.c_est)

    def timeout_ms(self, attempt: int) -> float:
        """Clamp the base timeout, then apply exponential backoff."""
        if attempt < 1:
            raise ValueError("Attempt must be positive")
        base = self.initial_ms
        if self.srtt is not None:
            base = self.srtt + 4 * self.rttvar + self.c_est
        base = max(self.MIN_MS, min(self.MAX_MS, base))
        return ldexp(base, attempt - 1)
