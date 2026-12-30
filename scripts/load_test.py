"""Concurrent checkout & race-condition load test for SY Company.

Tests:
1. Row-level locking (`SELECT ... FOR UPDATE`) prevents overselling when N buyers
   simultaneously try to buy a low-stock SKU.
2. `Idempotency-Key` replay returns the exact original response without double-charging.

Usage:
    python scripts/load_test.py --sku SY-HOM-003 --buyers 15 --qty 1
"""

import argparse
import asyncio
import time
import uuid
from collections import Counter

import httpx


async def place_order(
    client: httpx.AsyncClient,
    order_url: str,
    sku: str,
    qty: int,
    buyer_idx: int,
    idem_key: str,
    force_payment: str | None,
) -> tuple[int, dict]:
    payload = {
        "customer_name": f"Load Tester {buyer_idx}",
        "customer_email": f"tester{buyer_idx}@example.com",
        "shipping_address": f"{buyer_idx} Load Test Lane, Bengaluru",
        "items": [{"sku": sku, "quantity": qty}],
        "mock_payment_outcome": force_payment,
    }
    resp = await client.post(
        f"{order_url}/orders",
        json=payload,
        headers={"Idempotency-Key": idem_key},
        timeout=30.0,
    )
    try:
        body = resp.json()
    except Exception:
        body = {"raw": resp.text}
    return resp.status_code, body


async def run_load_test(catalog_url: str, order_url: str, sku: str, buyers: int, qty: int) -> None:
    async with httpx.AsyncClient() as client:
        # 1. Inspect starting stock
        prod_res = await client.get(f"{catalog_url}/products/{sku}")
        if prod_res.status_code != 200:
            raise SystemExit(f"Could not fetch SKU {sku}: {prod_res.status_code} {prod_res.text}")
        start_stock = prod_res.json()["stock_quantity"]
        print(f"\n[1] Starting stock for {sku}: {start_stock}")
        print(f"[2] Launching {buyers} concurrent checkouts (qty={qty}, forced payment=success)...")

        # 2. Fire concurrent orders
        start_time = time.perf_counter()
        tasks = [
            place_order(client, order_url, sku, qty, i, str(uuid.uuid4()), "success")
            for i in range(1, buyers + 1)
        ]
        results = await asyncio.gather(*tasks)
        elapsed = time.perf_counter() - start_time

        counts = Counter(status for status, _ in results)
        succeeded = counts.get(201, 0)
        conflicts = counts.get(409, 0)
        payment_failed = counts.get(402, 0)

        # 3. Verify final stock
        prod_after = (await client.get(f"{catalog_url}/products/{sku}")).json()
        end_stock = prod_after["stock_quantity"]
        expected_stock = start_stock - (succeeded * qty)

        print(f"[3] Completed in {elapsed:.2f}s -> {dict(counts)}")
        print(f"    201 Created (Paid):       {succeeded}")
        print(f"    409 Conflict (Out/Lock):  {conflicts}")
        print(f"    402 Payment Required:     {payment_failed}")
        print(f"    Final stock:              {end_stock} (expected: {expected_stock})")

        assert end_stock >= 0, f"FAIL: Oversold! Negative stock: {end_stock}"
        assert end_stock == expected_stock, f"FAIL: Stock mismatch! got {end_stock}, expected {expected_stock}"
        print("    PASS: Zero overselling verified!")

        # 4. Verify Idempotency-Key replay
        print("\n[4] Testing Idempotency-Key replay...")
        shared_key = f"idem-test-{uuid.uuid4()}"
        s1, b1 = await place_order(client, order_url, sku, 1, 999, shared_key, "success")
        s2, b2 = await place_order(client, order_url, sku, 1, 999, shared_key, "success")
        print(f"    First call:  HTTP {s1}, order_id={b1.get('id')}")
        print(f"    Second call: HTTP {s2}, order_id={b2.get('id')}")
        if s1 == 201:
            assert s1 == s2 and b1.get("id") == b2.get("id"), "FAIL: Idempotent replay mismatch!"
            print("    PASS: Idempotent replay returned identical order!")
        else:
            print(f"    SKIP: SKU had no stock left for idempotency test (HTTP {s1}). Restock via Warehouse Portal and re-run.")


def main() -> None:
    parser = argparse.ArgumentParser(description="SY Company concurrent checkout load test")
    parser.add_argument("--catalog-url", default="http://localhost:8001")
    parser.add_argument("--order-url", default="http://localhost:8002")
    parser.add_argument("--sku", default="SY-HOM-003", help="Target SKU (default low-stock SKU: SY-HOM-003)")
    parser.add_argument("--buyers", type=int, default=12, help="Number of concurrent buyers")
    parser.add_argument("--qty", type=int, default=1, help="Quantity per order")
    args = parser.parse_args()

    asyncio.run(run_load_test(args.catalog_url, args.order_url, args.sku, args.buyers, args.qty))


if __name__ == "__main__":
    main()
