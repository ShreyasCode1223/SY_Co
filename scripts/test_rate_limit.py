"""SY Company — Sprint 3 Sliding-Window Rate Limiter Verification Script.

Sends 7 rapid POST /orders requests for the same user (with valid @example.com email
and distinct Idempotency-Keys):
  - Verifies requests 1..5 are NOT 429 and include X-RateLimit-Limit / X-RateLimit-Remaining.
  - Verifies requests 6..7 return 429 Too Many Requests with valid Retry-After & trace_id.
  - Sleeps ORDER_RATE_LIMIT_WINDOW_SEC + 1 seconds.
  - Sends 1 more request and verifies the sliding window reset allows it through.

Usage:
    python scripts/test_rate_limit.py
    python scripts/test_rate_limit.py --max 5 --window 10
"""

from __future__ import annotations

import argparse
import sys
import time
import uuid
from dataclasses import dataclass

import httpx

ORDER_URL = "http://localhost:8002"
WAREHOUSE_URL = "http://localhost:8003"
CATALOG_URL = "http://localhost:8001"
SKU = "SY-ACC-001"


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str


def ensure_stock(client: httpx.Client, sku: str, min_stock: int = 10) -> None:
    r = client.get(f"{CATALOG_URL}/products/{sku}")
    r.raise_for_status()
    stock = int(r.json()["stock_quantity"])
    if stock < min_stock:
        add_qty = min_stock - stock + 5
        rr = client.post(
            f"{WAREHOUSE_URL}/warehouse/inventory/restock",
            json={"sku": sku, "quantity": add_qty},
        )
        rr.raise_for_status()
        print(f"[prep] Restocked {sku} by +{add_qty} (now {rr.json()['new_stock']})")


def send_order(client: httpx.Client, email: str, idx: int) -> httpx.Response:
    return client.post(
        f"{ORDER_URL}/orders",
        headers={"Idempotency-Key": f"rl-test-{idx}-{uuid.uuid4().hex}"},
        json={
            "customer_name": "Rate Limit Tester",
            "customer_email": email,
            "shipping_address": "10 Edge Guard Rd, Bengaluru 560001",
            "items": [{"sku": SKU, "quantity": 1}],
            # Use forced failure so tests don't clutter paid orders/invoices unnecessarily
            "mock_payment_outcome": "fail",
        },
        timeout=20.0,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Test Redis sliding-window rate limiter on POST /orders")
    parser.add_argument("--max", dest="limit_max", type=int, default=5, help="ORDER_RATE_LIMIT_MAX")
    parser.add_argument("--window", dest="window_sec", type=int, default=10, help="ORDER_RATE_LIMIT_WINDOW_SEC")
    parser.add_argument("--burst", type=int, default=7, help="Number of rapid requests to send")
    args = parser.parse_args()

    email = f"ratelimit-{uuid.uuid4().hex[:8]}@example.com"
    print(f"Target user : {email}")
    print(f"Config      : max={args.limit_max}, window={args.window_sec}s, burst={args.burst}")

    checks: list[CheckResult] = []
    with httpx.Client() as client:
        health = client.get(f"{ORDER_URL}/health", timeout=5.0)
        if health.status_code != 200:
            raise SystemExit(f"order-service unhealthy: {health.status_code} {health.text}")

        ensure_stock(client, SKU, min_stock=5)

        print(f"\n[1] Sending {args.burst} rapid POST /orders requests...")
        responses: list[httpx.Response] = []
        for i in range(1, args.burst + 1):
            r = send_order(client, email, i)
            responses.append(r)
            limit_hdr = r.headers.get("X-RateLimit-Limit", "-")
            rem_hdr = r.headers.get("X-RateLimit-Remaining", "-")
            retry_hdr = r.headers.get("Retry-After", "-")
            print(
                f"  req #{i}: HTTP {r.status_code} | "
                f"limit={limit_hdr} remaining={rem_hdr} retry_after={retry_hdr}"
            )

        # Check 1: requests 1..max are NOT 429 and carry rate limit headers
        allowed_slice = responses[: args.limit_max]
        allowed_ok = all(
            r.status_code != 429
            and r.headers.get("X-RateLimit-Limit") == str(args.limit_max)
            and r.headers.get("X-RateLimit-Remaining") is not None
            for r in allowed_slice
        )
        checks.append(
            CheckResult(
                f"Requests 1-{args.limit_max} allowed (not 429)",
                allowed_ok,
                f"statuses={[r.status_code for r in allowed_slice]}",
            )
        )

        # Check 2: requests max+1..burst return 429 with valid Retry-After + trace_id
        blocked_slice = responses[args.limit_max :]
        blocked_ok = True
        blocked_details = []
        for r in blocked_slice:
            retry_hdr = r.headers.get("Retry-After")
            try:
                body = r.json()
            except Exception:
                body = {}
            valid_retry = retry_hdr is not None and retry_hdr.isdigit() and int(retry_hdr) >= 1
            valid_body = (
                "retry_after_seconds" in body
                and "trace_id" in body
                and "Rate limit exceeded" in str(body.get("detail", ""))
            )
            if not (r.status_code == 429 and valid_retry and valid_body):
                blocked_ok = False
            blocked_details.append(f"{r.status_code}(Retry-After={retry_hdr})")

        checks.append(
            CheckResult(
                f"Requests {args.limit_max + 1}-{args.burst} return 429",
                blocked_ok,
                ", ".join(blocked_details),
            )
        )

        # Check 3: Wait for sliding window to expire and confirm next request is allowed
        wait_sec = args.window_sec + 1
        print(f"\n[2] Sleeping {wait_sec}s for sliding window reset...")
        time.sleep(wait_sec)

        r_after = send_order(client, email, args.burst + 1)
        rem_after = r_after.headers.get("X-RateLimit-Remaining", "-")
        reset_ok = r_after.status_code != 429 and rem_after == str(args.limit_max - 1)
        print(
            f"  req #{args.burst + 1} (post-window): HTTP {r_after.status_code} | "
            f"limit={r_after.headers.get('X-RateLimit-Limit', '-')} remaining={rem_after}"
        )
        checks.append(
            CheckResult(
                f"Post-window reset (+{wait_sec}s) allowed",
                reset_ok,
                f"status={r_after.status_code}, remaining={rem_after}",
            )
        )

    print("\n" + "=" * 78)
    print("SY COMPANY — SPRINT 3 RATE LIMITER VERIFICATION SUMMARY")
    print("=" * 78)
    print(f"{'Check':<42} {'Result':<8} {'Details'}")
    print("-" * 78)
    for c in checks:
        print(f"{c.name:<42} {'PASS' if c.passed else 'FAIL':<8} {c.detail}")
    print("=" * 78)
    passed = sum(1 for c in checks if c.passed)
    print(f"Total: {passed}/{len(checks)} checks passed.")
    if passed != len(checks):
        sys.exit(1)


if __name__ == "__main__":
    main()
