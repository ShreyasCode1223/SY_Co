"""SY Company — Sprint 2.5 Chaos & Resilience Drills.

Runs 4 automated resilience drills against the local Docker Compose stack:
  Drill 1: Idempotency Replay (duplicate POST /orders -> same order_id, 1 stock decrement, 1 DB row)
  Drill 2: Payment Failure Rollback (HTTP 402 -> CANCELLED order, exact stock restored)
  Drill 3: Outbox Crash & Recovery (stop outbox-publisher -> order -> pending >= 1 -> start -> pending == 0 + invoice/notif)
  Drill 4: Dead-Letter Queue Routing (inject malformed event -> 3x retry -> dlq:orders, workers stay healthy)

Usage:
    python scripts/chaos_drills.py
    python scripts/chaos_drills.py --keep-dlq   # skip auto-cleanup of injected DLQ test message
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"

CATALOG_URL = "http://localhost:8001"
ORDER_URL = "http://localhost:8002"
WAREHOUSE_URL = "http://localhost:8003"
TARGET_SKU = "SY-ACC-001"  # plentiful stock (40 seeded)
POSTGRES_CONTAINER = "sy-postgres"
REDIS_CONTAINER = "sy-redis"
DB_USER = "sy_user"
DB_NAME = "sy_company"
DLQ_STREAM = "dlq:orders"
ORDERS_STREAM = "events:orders"


@dataclass
class DrillResult:
    name: str
    passed: bool
    detail: str
    trace_id: str | None = None
    order_id: str | None = None


def run_cmd(args: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, capture_output=True, text=True, check=check)


def psql_scalar(sql: str) -> str:
    res = run_cmd(
        [
            "docker", "exec", POSTGRES_CONTAINER,
            "psql", "-U", DB_USER, "-d", DB_NAME,
            "-t", "-A", "-c", sql,
        ]
    )
    return res.stdout.strip()


def compose_cmd(*subargs: str) -> subprocess.CompletedProcess[str]:
    return run_cmd(["docker", "compose", "-f", str(COMPOSE_FILE), *subargs])


def redis_cmd(*subargs: str) -> str:
    res = run_cmd(["docker", "exec", REDIS_CONTAINER, "redis-cli", *subargs])
    return res.stdout.strip()


def get_stock(client: httpx.Client, sku: str) -> int:
    r = client.get(f"{CATALOG_URL}/products/{sku}")
    r.raise_for_status()
    return int(r.json()["stock_quantity"])


def ensure_stock(client: httpx.Client, sku: str, min_stock: int = 10) -> None:
    current = get_stock(client, sku)
    if current < min_stock:
        add_qty = min_stock - current + 5
        r = client.post(
            f"{WAREHOUSE_URL}/warehouse/inventory/restock",
            json={"sku": sku, "quantity": add_qty},
        )
        r.raise_for_status()
        print(f"  [prep] Restocked {sku} by +{add_qty} (now {r.json()['new_stock']})")


def post_order(
    client: httpx.Client,
    sku: str,
    qty: int,
    idem_key: str,
    mock_payment_outcome: str,
    email: str,
    name: str = "Chaos Tester",
) -> httpx.Response:
    return client.post(
        f"{ORDER_URL}/orders",
        headers={"Idempotency-Key": idem_key},
        json={
            "customer_name": name,
            "customer_email": email,
            "shipping_address": "100 Resilience Ave, Bengaluru 560001",
            "items": [{"sku": sku, "quantity": qty}],
            "mock_payment_outcome": mock_payment_outcome,
        },
        timeout=20.0,
    )


def get_pipeline_health(client: httpx.Client) -> dict[str, Any]:
    r = client.get(f"{WAREHOUSE_URL}/warehouse/pipeline/health")
    r.raise_for_status()
    return r.json()


def drill_1_idempotency(client: httpx.Client) -> DrillResult:
    print("\n--- Drill 1: Idempotency Replay ---")
    ensure_stock(client, TARGET_SKU, min_stock=5)
    stock_before = get_stock(client, TARGET_SKU)
    idem_key = f"chaos-idem-{uuid.uuid4().hex}"
    email = f"idem-{uuid.uuid4().hex[:6]}@example.com"

    r1 = post_order(client, TARGET_SKU, 1, idem_key, "success", email, "Idem Drill")
    r2 = post_order(client, TARGET_SKU, 1, idem_key, "success", email, "Idem Drill")

    body1 = r1.json()
    body2 = r2.json()
    order_id = body1.get("id")
    trace_id = body1.get("trace_id")
    stock_after = get_stock(client, TARGET_SKU)
    replay_hdr = r2.headers.get("X-Idempotent-Replay", "false")

    order_rows = int(psql_scalar(f"SELECT COUNT(*) FROM orders WHERE id = '{order_id}';"))
    outbox_rows = int(
        psql_scalar(
            f"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = '{order_id}' AND event_type = 'order.paid';"
        )
    )

    ok = (
        r1.status_code == 201
        and r2.status_code == 201
        and body1.get("id") == body2.get("id")
        and replay_hdr.lower() == "true"
        and stock_after == stock_before - 1
        and order_rows == 1
        and outbox_rows == 1
    )
    detail = (
        f"r1={r1.status_code}, r2={r2.status_code} (replay={replay_hdr}), "
        f"same_id={body1.get('id') == body2.get('id')}, "
        f"stock={stock_before}->{stock_after}, orders={order_rows}, outbox={outbox_rows}"
    )
    print(f"  [{'PASS' if ok else 'FAIL'}] {detail}")
    return DrillResult("Drill 1: Idempotency Replay", ok, detail, trace_id=trace_id, order_id=order_id)


def drill_2_payment_rollback(client: httpx.Client) -> DrillResult:
    print("\n--- Drill 2: Payment Failure Rollback (402) ---")
    ensure_stock(client, TARGET_SKU, min_stock=5)
    stock_before = get_stock(client, TARGET_SKU)
    idem_key = f"chaos-fail-{uuid.uuid4().hex}"
    email = f"fail-{uuid.uuid4().hex[:6]}@example.com"

    r = post_order(client, TARGET_SKU, 2, idem_key, "fail", email, "Rollback Drill")
    body = r.json()
    order_id = body.get("id")
    trace_id = body.get("trace_id")
    stock_after = get_stock(client, TARGET_SKU)
    outbox_rows = int(
        psql_scalar(
            f"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = '{order_id}';"
        )
    )
    payment_status = psql_scalar(
        f"SELECT status FROM payments WHERE order_id = '{order_id}' ORDER BY processed_at DESC LIMIT 1;"
    )

    ok = (
        r.status_code == 402
        and body.get("status") == "CANCELLED"
        and stock_after == stock_before
        and outbox_rows == 0
        and payment_status == "FAILED"
    )
    detail = (
        f"http={r.status_code}, status={body.get('status')}, payment={payment_status}, "
        f"stock={stock_before}->{stock_after}, outbox_events={outbox_rows}"
    )
    print(f"  [{'PASS' if ok else 'FAIL'}] {detail}")
    return DrillResult("Drill 2: Payment Failure Rollback", ok, detail, trace_id=trace_id, order_id=order_id)


def drill_3_outbox_recovery(client: httpx.Client) -> DrillResult:
    print("\n--- Drill 3: Outbox Crash & Recovery ---")
    ensure_stock(client, TARGET_SKU, min_stock=5)
    email = f"outbox-{uuid.uuid4().hex[:6]}@example.com"
    order_id = None
    trace_id = None

    print("  [step] Stopping outbox-publisher...")
    compose_cmd("stop", "outbox-publisher")
    try:
        r = post_order(client, TARGET_SKU, 1, f"chaos-outbox-{uuid.uuid4().hex}", "success", email, "Outbox Drill")
        body = r.json()
        order_id = body.get("id")
        trace_id = body.get("trace_id")
        time.sleep(1.5)
        health_down = get_pipeline_health(client)
        pending_while_down = int(health_down["outbox_pending"])
        print(f"  [step] Order {str(order_id)[:8]} placed while worker down -> outbox_pending={pending_while_down}")
    finally:
        print("  [step] Starting outbox-publisher...")
        compose_cmd("start", "outbox-publisher")

    # Wait up to 20s for outbox_pending == 0, invoice generated, and notifications inserted
    deadline = time.time() + 20.0
    pending_after = -1
    invoice_count = 0
    notif_count = 0
    while time.time() < deadline:
        health_up = get_pipeline_health(client)
        pending_after = int(health_up["outbox_pending"])
        invoice_count = int(psql_scalar(f"SELECT COUNT(*) FROM invoices WHERE order_id = '{order_id}';"))
        notif_count = int(psql_scalar(f"SELECT COUNT(*) FROM notifications_log WHERE order_id = '{order_id}';"))
        if pending_after == 0 and invoice_count == 1 and notif_count >= 2:
            break
        time.sleep(1.0)

    ok = (
        r.status_code == 201
        and pending_while_down >= 1
        and pending_after == 0
        and invoice_count == 1
        and notif_count >= 2
    )
    detail = (
        f"http={r.status_code}, pending_down={pending_while_down}, "
        f"pending_recovered={pending_after}, invoices={invoice_count}, notifications={notif_count}"
    )
    print(f"  [{'PASS' if ok else 'FAIL'}] {detail}")
    return DrillResult("Drill 3: Outbox Crash & Recovery", ok, detail, trace_id=trace_id, order_id=order_id)


def find_dlq_ids_for_marker(marker: str) -> list[str]:
    raw = redis_cmd("XRANGE", DLQ_STREAM, "-", "+")
    if not raw:
        return []
    lines = [line.strip() for line in raw.splitlines()]
    ids: list[str] = []
    current_id: str | None = None
    prev_line = ""
    for line in lines:
        parts = line.split("-")
        # Skip field values like original_msg_id which also match "<ms>-<seq>"
        if (
            prev_line != "original_msg_id"
            and len(parts) == 2
            and len(parts[0]) >= 10
            and all(p.isdigit() for p in parts)
        ):
            current_id = line
        elif marker in line and current_id and current_id not in ids:
            ids.append(current_id)
        prev_line = line
    return ids


def cleanup_dlq_ids(msg_ids: list[str]) -> int:
    if not msg_ids:
        return 0
    return int(redis_cmd("XDEL", DLQ_STREAM, *msg_ids))


def drill_4_dlq_routing(client: httpx.Client, keep_dlq: bool = False) -> DrillResult:
    print("\n--- Drill 4: Dead-Letter Queue (dlq:orders) Routing ---")
    marker = f"chaos-poison-{uuid.uuid4().hex[:8]}"
    dlq_before = int(get_pipeline_health(client)["dlq_stream_length"])

    # Inject a malformed payload that causes json.loads() to fail in both workers
    injected_id = redis_cmd(
        "XADD", ORDERS_STREAM, "*",
        "event_id", marker,
        "event_type", "order.paid",
        "aggregate_type", "order",
        "aggregate_id", marker,
        "trace_id", marker,
        "payload", "{MALFORMED_JSON_FOR_CHAOS_DRILL",
    )
    print(f"  [step] Injected poison message {injected_id} (marker={marker})")

    # Wait up to 25s for both consumer groups (fulfillment-group & notification-group) to retry 3x and DLQ it
    deadline = time.time() + 25.0
    matched_ids: list[str] = []
    while time.time() < deadline:
        matched_ids = find_dlq_ids_for_marker(marker)
        # Expect 2 DLQ entries: one from fulfillment-group, one from notification-group
        if len(matched_ids) >= 2:
            break
        time.sleep(1.5)

    dlq_after = int(get_pipeline_health(client)["dlq_stream_length"])
    print(f"  [step] DLQ length: {dlq_before} -> {dlq_after}, matched poison entries: {len(matched_ids)}")

    # Verify workers are still alive and process a subsequent valid order cleanly
    ensure_stock(client, TARGET_SKU, min_stock=5)
    r_valid = post_order(
        client,
        TARGET_SKU,
        1,
        f"chaos-post-dlq-{uuid.uuid4().hex}",
        "success",
        f"after-dlq-{uuid.uuid4().hex[:6]}@example.com",
        "Post-DLQ Drill",
    )
    valid_body = r_valid.json()
    valid_order_id = valid_body.get("id")
    valid_trace_id = valid_body.get("trace_id")

    valid_invoice = 0
    valid_notif = 0
    deadline2 = time.time() + 15.0
    while time.time() < deadline2:
        valid_invoice = int(psql_scalar(f"SELECT COUNT(*) FROM invoices WHERE order_id = '{valid_order_id}';"))
        valid_notif = int(psql_scalar(f"SELECT COUNT(*) FROM notifications_log WHERE order_id = '{valid_order_id}';"))
        if valid_invoice == 1 and valid_notif >= 2:
            break
        time.sleep(1.0)

    cleaned = 0
    if not keep_dlq and matched_ids:
        cleaned = cleanup_dlq_ids(matched_ids)
        print(f"  [cleanup] Removed {cleaned} test poison message(s) from {DLQ_STREAM}")
    elif keep_dlq:
        print(f"  [note] --keep-dlq set; left {len(matched_ids)} test message(s) in {DLQ_STREAM}")

    ok = (
        len(matched_ids) >= 2
        and r_valid.status_code == 201
        and valid_invoice == 1
        and valid_notif >= 2
    )
    detail = (
        f"dlq_entries={len(matched_ids)} (expected 2: fulfillment+notification), "
        f"cleaned={cleaned}, post_dlq_order={r_valid.status_code}, "
        f"invoice={valid_invoice}, notifs={valid_notif}"
    )
    print(f"  [{'PASS' if ok else 'FAIL'}] {detail}")
    return DrillResult("Drill 4: DLQ Routing & Worker Resilience", ok, detail, trace_id=valid_trace_id, order_id=valid_order_id)


def print_summary(results: list[DrillResult]) -> None:
    print("\n" + "=" * 86)
    print("SY COMPANY — SPRINT 2.5 CHAOS DRILLS SUMMARY")
    print("=" * 86)
    print(f"{'Drill':<42} {'Result':<8} {'Details'}")
    print("-" * 86)
    for res in results:
        status = "PASS" if res.passed else "FAIL"
        print(f"{res.name:<42} {status:<8} {res.detail}")
    print("=" * 86)
    total_pass = sum(1 for r in results if r.passed)
    print(f"Total: {total_pass}/{len(results)} drills passed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="SY Company Sprint 2.5 Chaos Drills")
    parser.add_argument("--keep-dlq", action="store_true", help="Do not delete injected test messages from dlq:orders")
    args = parser.parse_args()

    with httpx.Client() as client:
        # Sanity check services
        for name, url in [("catalog", CATALOG_URL), ("order", ORDER_URL), ("warehouse", WAREHOUSE_URL)]:
            r = client.get(f"{url}/health", timeout=5.0)
            if r.status_code != 200:
                raise SystemExit(f"Service '{name}' unhealthy at {url}: {r.status_code} {r.text}")

        results = [
            drill_1_idempotency(client),
            drill_2_payment_rollback(client),
            drill_3_outbox_recovery(client),
            drill_4_dlq_routing(client, keep_dlq=args.keep_dlq),
        ]

    print_summary(results)
    if results[0].trace_id:
        print(f"\nTip: trace Drill 1 order with:\n  python scripts/trace_order.py {results[0].trace_id}")

    if not all(r.passed for r in results):
        sys.exit(1)


if __name__ == "__main__":
    main()
