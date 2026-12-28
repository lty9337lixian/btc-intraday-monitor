"""Fail closed on stale budgets. Reserve the original collector's future growth first."""
from dataclasses import dataclass

MiB, GiB = 1024**2, 1024**3
TRIGGER = 15 * GiB // 2
CAP = 3 * GiB
# Keep the old 6 GiB floor, main DB growth and extra room for WAL, fs and other writers.
FIXED = 6 * GiB + GiB + 512 * MiB
# Fixed credit between free-space observations. Includes headers, zlib output and receipts.
BURST = 8 * MiB


class Paused(RuntimeError):
    """A local safety condition prevents spending any more bytes."""


def require(ok, why):
    if not ok:
        raise ValueError(why)


def natural(value):
    return type(value) is int and 0 <= value < 2**63


@dataclass(frozen=True)
class Budget:
    depth: int             # old .gz bytes, may be a conservative earlier reading
    trades: int            # old persistent base DB only, no WAL credit
    review: int            # same
    free: int              # available bytes on the same device at checked_ms
    checked_ms: int        # monotonic
    quiet: bool            # fail closed on pressure or missing telemetry

    def __post_init__(self):
        require(all(natural(v) for v in (self.depth, self.trades, self.review, self.free,
                                         self.checked_ms)) and type(self.quiet) is bool,
                "invalid_budget")

    @property
    def reserve(self):
        return (FIXED + max(0, 8 * GiB - self.depth)
                + max(0, 4 * GiB - self.trades) + max(0, GiB - self.review))

    def check(self, mono, spent=0):
        if not natural(mono) or not 0 <= mono - self.checked_ms <= 15_000:
            raise Paused("stale_budget")
        if self.depth < TRIGGER:
            raise Paused("standby")
        if not self.quiet:
            raise Paused("pressure")
        if not natural(spent) or spent > BURST or self.free <= self.reserve + BURST:
            raise Paused("reserve")
