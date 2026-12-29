"""Run with python3.14 -m unittest -v in the directory containing both files."""
import asyncio
import unittest
from dataclasses import FrozenInstanceError, dataclass

from risk_gate import Order, RiskGate


@dataclass
class OldOrder:
    oid: str
    notional: float
    symbol: str


class OldGate:
    def __init__(self, max_notional: float, max_per_sym: int):
        self.max_notional = max_notional
        self.max_per_sym = max_per_sym
        self.used_notional = 0.0
        self.sym_counts: dict[str, int] = {}
        self.seen_oids: set[str] = set()
        self.lock = asyncio.Lock()

    async def submit(self, order: OldOrder) -> bool:
        if order.oid in self.seen_oids:
            return False
        async with self.lock:
            if self.used_notional + order.notional > self.max_notional:
                return False
            await asyncio.sleep(0.01)
            cnt = self.sym_counts.get(order.symbol, 0)
            if cnt >= self.max_per_sym:
                return False
            self.used_notional += order.notional
            self.sym_counts[order.symbol] = cnt + 1
            self.seen_oids.add(order.oid)
            return True

    async def release(self, order: OldOrder) -> None:
        self.used_notional -= order.notional
        self.sym_counts[order.symbol] -= 1


class ReproduceOriginal(unittest.IsolatedAsyncioTestCase):
    async def test_double_accept(self):
        g = OldGate(100, 2)
        o = OldOrder("x", 40, "QQQ")
        a = asyncio.create_task(g.submit(o), eager_start=True)
        self.assertTrue(g.lock.locked())
        b = asyncio.create_task(g.submit(o), eager_start=True)
        self.assertEqual(await asyncio.gather(a, b), [True, True])
        self.assertEqual((g.used_notional, g.sym_counts, g.seen_oids),
                         (80, {"QQQ": 2}, {"x"}))

    async def test_pending_partial_write(self):
        g = OldGate(100, 1)
        o = OldOrder("x", 60, "QQQ")
        a = asyncio.create_task(g.submit(o), eager_start=True)
        with self.assertRaises(KeyError):
            await g.release(o)
        self.assertEqual(g.used_notional, -60)
        self.assertTrue(await a)
        self.assertEqual(g.used_notional, 0)
        self.assertTrue(await g.submit(OldOrder("y", 100, "SPY")))

    async def test_change_after_precheck(self):
        g = OldGate(100, 1)
        o = OldOrder("x", 40, "QQQ")
        a = asyncio.create_task(g.submit(o), eager_start=True)
        o.notional = 140
        self.assertTrue(await a)
        self.assertEqual(g.used_notional, 140)

    async def test_double_release(self):
        g = OldGate(100, 1)
        o = OldOrder("x", 40, "QQQ")
        self.assertTrue(await g.submit(o))
        await asyncio.gather(g.release(o), g.release(o))
        self.assertEqual((g.used_notional, g.sym_counts), (-40, {"QQQ": -1}))

    async def test_roundoff_and_nan(self):
        g = OldGate(0.3, 3)
        self.assertTrue(await g.submit(OldOrder("a", 0.1, "QQQ")))
        self.assertFalse(await g.submit(OldOrder("b", 0.2, "QQQ")))
        self.assertTrue(await g.submit(OldOrder("c", float("nan"), "QQQ")))
        self.assertTrue(await g.submit(OldOrder("d", 1000, "QQQ")))


class Checks:
    def __init__(self):
        self.ready = asyncio.Event()
        self.calls = []

    async def __call__(self, order):
        self.calls.append(order.oid)
        await self.ready.wait()
        return True


class Fixed(unittest.IsolatedAsyncioTestCase):
    async def test_single_flight_and_terminal_replay(self):
        check = Checks()
        g = RiskGate(100, 2, check=check)
        o = Order("x", 40, "qqq")
        a = asyncio.create_task(g.submit(o), eager_start=True)
        self.assertEqual(g.status("x"), "pending")
        self.assertFalse(await g.submit(o))
        self.assertFalse(await g.submit(Order("x", 20, "SPY")))
        self.assertFalse(await g.release(o))
        self.assertEqual(check.calls, ["x"])
        self.assertEqual(g.snapshot(), (0, {}))
        check.ready.set()
        self.assertTrue(await a)
        self.assertEqual(g.status("x"), "active")
        self.assertFalse(await g.submit(o))
        self.assertFalse(await g.release(Order("x", 20, "QQQ")))
        self.assertFalse(await g.release(Order("x", 40, "SPY")))
        self.assertFalse(await g.release(Order("y", 40, "QQQ")))
        self.assertEqual(g.snapshot(), (4000, {"QQQ": 1}))
        results = await asyncio.gather(g.release(o), g.release(o))
        self.assertCountEqual(results, [True, False])
        self.assertEqual(g.status("x"), "released")
        self.assertFalse(await g.submit(o))
        self.assertEqual(g.snapshot(), (0, {}))

    async def test_parallel_recheck_each_limit(self):
        for cap, per, sym in [(100, 2, "SPY"), (150, 1, "QQQ")]:
            c = Checks()
            g = RiskGate(cap, per, check=c)
            orders = [Order("a", 60, "QQQ"), Order("b", 60, sym)]
            tasks = [asyncio.create_task(g.submit(o), eager_start=True)
                     for o in orders]
            self.assertEqual(c.calls, ["a", "b"])
            c.ready.set()
            results = await asyncio.gather(*tasks)
            self.assertCountEqual(results, [True, False])
            winner = orders[results.index(True)]
            self.assertEqual(g.snapshot(), (6000, {winner.symbol: 1}))
            self.assertTrue(await g.release(winner))
            self.assertTrue(await g.submit(orders[results.index(False)]))

    async def test_release_while_unrelated_check_runs(self):
        c = Checks()
        c.ready.set()
        g = RiskGate(100, 2, check=c)
        x, y = Order("x", 40, "QQQ"), Order("y", 60, "QQQ")
        self.assertTrue(await g.submit(x))
        c.ready.clear()
        t = asyncio.create_task(g.submit(y), eager_start=True)
        self.assertTrue(await g.release(x))
        c.ready.set()
        self.assertTrue(await t)
        self.assertFalse(await g.release(x))
        self.assertEqual(g.snapshot(), (6000, {"QQQ": 1}))

    async def test_cancellation_running_and_queued(self):
        c = Checks()
        g = RiskGate(100, 2, check=c, parallel=1)
        orders = [Order(k, 40, "QQQ") for k in "ab"]
        tasks = [asyncio.create_task(g.submit(o), eager_start=True)
                 for o in orders]
        self.assertEqual(c.calls, ["a"])
        for t in reversed(tasks):
            t.cancel()
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t
        self.assertEqual(g.snapshot(), (0, {}))
        for o in orders:
            self.assertEqual(g.status(o.oid), "unknown")
        c.ready.set()
        self.assertTrue(await g.submit(orders[0]))

    async def test_swallowed_cancel_does_not_commit(self):
        async def check(order):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return True

        g = RiskGate(100, 2, check=check)
        t = asyncio.create_task(g.submit(Order("x", 50, "QQQ")), eager_start=True)
        t.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await t
        self.assertEqual(g.snapshot(), (0, {}))
        self.assertEqual(g.status("x"), "unknown")

    async def test_swallowed_timeout_does_not_commit(self):
        async def check(order):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return True

        g = RiskGate(1, 1, check=check, timeout=0.02)
        with self.assertRaises(TimeoutError):
            await g.submit(Order("x", 1, "QQQ"))
        self.assertEqual(g.status("x"), "unknown")
        self.assertEqual(g.snapshot(), (0, {}))

    async def test_timeout(self):
        c = Checks()
        g = RiskGate(1, 1, check=c, timeout=0.02)
        with self.assertRaises(TimeoutError):
            await g.submit(Order("a", 1, "QQQ"))
        self.assertEqual(g.status("a"), "unknown")
        self.assertEqual(g.snapshot(), (0, {}))

    async def test_reject_exception_retry(self):
        results = iter([False, 1, OSError("offline"), True])

        async def check(order):
            result = next(results)
            if isinstance(result, Exception):
                raise result
            return result

        g = RiskGate(1, 1, check=check)
        o = Order("x", 1, "SPY")
        self.assertFalse(await g.submit(o))
        self.assertFalse(await g.submit(o))
        with self.assertRaises(OSError):
            await g.submit(o)
        self.assertEqual(g.snapshot(), (0, {}))
        self.assertTrue(await g.submit(o))

    async def test_validation_and_exact_amount(self):
        for bad in (0, -1, True, 0.001, float("nan"), float("inf"), -float("inf")):
            with self.assertRaises(ValueError):
                Order("x", bad, "QQQ")
            with self.assertRaises(ValueError):
                RiskGate(bad, 1)
        for bad in (0, 1.5, -1, True, float("nan")):
            with self.assertRaises(ValueError):
                RiskGate(1, bad)
        for oid, symbol in [("", "QQQ"), ("x", ""), ("x ", "SPY"), ("x", [])]:
            with self.assertRaises(ValueError):
                Order(oid, 1, symbol)
        g = RiskGate(0.3, 2)
        a, b = Order("a", 0.1, "qqq"), Order("b", 0.2, "QQQ")
        with self.assertRaises(FrozenInstanceError):
            a.notional = 100
        self.assertTrue(await g.submit(a))
        self.assertTrue(await g.submit(b))
        g.snapshot()[1].clear()
        self.assertEqual(g.snapshot(), (30, {"QQQ": 2}))
        self.assertTrue(await g.release(a))
        self.assertTrue(await g.release(b))
        self.assertEqual(g.snapshot(), (0, {}))

    async def test_threads(self):
        loop = asyncio.get_running_loop()
        g = RiskGate(100, 10)
        o = Order("x", 10, "QQQ")
        with self.assertRaises(RuntimeError):
            await asyncio.to_thread(asyncio.run, g.submit(o))

        def via_owner():
            return asyncio.run_coroutine_threadsafe(g.submit(o), loop).result(5)

        results = await asyncio.gather(*(asyncio.to_thread(via_owner) for _ in range(8)))
        self.assertEqual(sum(results), 1)
        self.assertEqual(g.snapshot(), (1000, {"QQQ": 1}))


class Load(unittest.TestCase):
    def test_10000_submits_and_releases(self):
        async def check(order):
            await asyncio.sleep(0)
            return True

        async def run():
            g = RiskGate(100, 7, check=check, parallel=8, timeout=15)
            orders = [Order(str(i), 1, "S" + str(i % 18)) for i in range(1000)]
            results = await asyncio.gather(*(g.submit(o) for o in orders * 10))
            used, counts = g.snapshot()
            self.assertEqual(sum(results), 100)
            self.assertEqual(used, 10000)
            self.assertEqual(sum(counts.values()), 100)
            self.assertLessEqual(max(counts.values()), 7)
            releases = await asyncio.gather(*(g.release(o) for o in orders * 10))
            self.assertEqual(sum(releases), 100)
            self.assertEqual(g.snapshot(), (0, {}))

        asyncio.run(run(), debug=False)


if __name__ == "__main__":
    unittest.main()
