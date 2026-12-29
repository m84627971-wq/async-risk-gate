# Async Risk Gate

A small, dependency-free Python 3.14 reference implementation of a **single-event-loop, in-memory** admission gate for order simulations and concurrency education.

## What it demonstrates

- Exact integer-cent accounting and finite amount validation.
- Duplicate order-ID rejection and single-flight admission.
- Bounded asynchronous checks with deadlines and cancellation handling.
- Atomic revalidation and commit with no await between them.
- Idempotent matching release, including a terminal record of accepted order IDs.
- Regression examples for common concurrency mistakes and a synthetic 10,000-attempt load test.

## Run

```sh
python3.14 -m unittest -v test_risk_gate
```

```python
import asyncio
from risk_gate import Order, RiskGate

async def main():
    gate = RiskGate(100, 2)
    order = Order("example-1", 25, "DEMO")
    accepted = await gate.submit(order)
    print(accepted, gate.snapshot())
    if accepted:
        await gate.release(order)

asyncio.run(main())
```

## Scope and limitations

This is an educational reference using synthetic orders, not a production trading or brokerage integration. The demonstration check is a simulated success, not a genuine risk check. No brokerage credentials, connection or order routing are included. It supports one owning asyncio event loop; use an explicitly designed durable, multi-process architecture for other deployment patterns. The in-memory order-ID tombstones grow with accepted orders and are lost on restart. Timeouts rely on cooperative async checks; a check that blocks or never returns cannot be forcibly stopped by this gate. No real-money trading, correctness guarantee for all schedules, or investment performance is implied.

The project was originally developed as a concurrency review and regression-test exercise in December 2026, using AI-assisted development. The tests reproduce known defective baseline behavior deliberately and exercise the corrected gate.

## Maintenance

Issues and reproducible examples are welcome. Please use synthetic data, never brokerage credentials or personal information.
