"""Python 3.14. Single-loop, in-memory admission gate. No order routing."""
import asyncio
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from decimal import Decimal


def _cents(x: int | float) -> int:
    # Interpret the shortest decimal spelling in major currency units.
    if type(x) is int and x > 0:
        return x * 100
    if type(x) is float and math.isfinite(x) and x > 0:
        n, d = Decimal(str(x)).as_integer_ratio()
        q, r = divmod(n * 100, d)
        if not r:
            return q
    raise ValueError("expected positive finite amount in whole cents")


@dataclass(frozen=True, slots=True)
class Order:
    oid: str
    notional: int | float
    symbol: str

    def __post_init__(self) -> None:
        for s in (self.oid, self.symbol):
            if type(s) is not str or not s or s != s.strip():
                raise ValueError("invalid oid or symbol")
        if not self.symbol.isascii():
            raise ValueError("expected ASCII symbol")
        object.__setattr__(self, "symbol", self.symbol.upper())
        _cents(self.notional)


async def demo_check(order: Order) -> bool:
    # Simulated read-only check. Supply a real check before deployment.
    await asyncio.sleep(0.01)
    return True


class RiskGate:
    def __init__(self, max_notional: int | float, max_per_sym: int, *,
                 check: Callable[[Order], Awaitable[bool]] = demo_check,
                 timeout: float = 2.0, parallel: int = 16):
        self._loop = asyncio.get_running_loop()
        self._limit = _cents(max_notional)
        if any(type(v) is not int or v < 1 for v in (max_per_sym, parallel)):
            raise ValueError("expected positive integer limits")
        if type(timeout) not in (int, float) or not 0 < timeout < math.inf:
            raise ValueError("invalid timeout")
        self._per = max_per_sym
        self._check = check
        self._timeout = float(timeout)
        self._slots = asyncio.Semaphore(parallel)
        self._pending: set[str] = set()
        # Missing = never accepted, tuple = active, None = released.
        self._book: dict[str, tuple[int, str] | None] = {}
        self._used = 0
        self._counts: dict[str, int] = {}

    def _owner(self) -> None:
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("use the owning event loop")

    def snapshot(self) -> tuple[int, dict[str, int]]:
        """Return committed cents and a copy of counts."""
        self._owner()
        return self._used, self._counts.copy()

    def status(self, oid: str) -> str:
        self._owner()
        if type(oid) is not str:
            raise TypeError("expected str")
        if oid in self._pending:
            return "pending"
        if oid not in self._book:
            return "unknown"
        return "released" if self._book[oid] is None else "active"

    def _fits(self, amount: int, sym: str) -> bool:
        return (self._used + amount <= self._limit
                and self._counts.get(sym, 0) < self._per)

    async def submit(self, order: Order) -> bool:
        """False includes a concurrent attempt. Only True grants admission."""
        self._owner()
        if type(order) is not Order:
            raise TypeError("expected Order")
        oid, amount, sym = order.oid, _cents(order.notional), order.symbol
        if oid in self._pending or oid in self._book or not self._fits(amount, sym):
            return False

        task = asyncio.current_task()
        if task is None or task.cancelling():
            raise asyncio.CancelledError
        self._pending.add(oid)
        try:
            deadline = self._loop.time() + self._timeout
            async with asyncio.timeout_at(deadline) as timer:
                async with self._slots:
                    if self._loop.time() >= deadline:
                        raise TimeoutError
                    ok = await self._check(order)

            if task.cancelling():
                raise asyncio.CancelledError
            if timer.expired() or self._loop.time() >= deadline:
                raise TimeoutError
            # No suspension or external calls from recheck through commit.
            if ok is not True or not self._fits(amount, sym):
                return False
            self._book[oid] = (amount, sym)
            self._used += amount
            self._counts[sym] = self._counts.get(sym, 0) + 1
            return True
        finally:
            self._pending.remove(oid)

    async def release(self, order: Order) -> bool:
        """Only active matching orders can be released. Does not cancel submit."""
        self._owner()
        if type(order) is not Order:
            raise TypeError("expected Order")
        entry = self._book.get(order.oid)
        if entry is None or entry != (_cents(order.notional), order.symbol):
            return False
        amount, sym = entry
        left = self._counts[sym] - 1
        self._book[order.oid] = None
        self._used -= amount
        if left:
            self._counts[sym] = left
        else:
            del self._counts[sym]
        return True
