"""SY Company — Single-Order Chronological Trace Debugger.

Given a trace_id OR order_id (UUID), queries PostgreSQL state and Docker logs across:
  - order-service
  - outbox-publisher
  - fulfillment-worker
  - notification-worker
  - warehouse-service

and prints a clean, chronological timeline for that single order.

Usage:
    python scripts/trace_order.py <trace_id_or_order_id>
"""

from __future__ import annotations

import json
import subprocess
import sys
import uuid
from dataclasses import dataclass
from typing import Any

POSTGRES_CONTAINER = "sy-postgres"
DB_USER = "sy_user"
DB_NAME = "sy_company"

LOG_CONTAINERS = [
    "sy-order-service",
    "sy-outbox-publisher",
    "sy-fulfillment-worker",
    "sy-notification-worker",
    "sy-warehouse-service",
]


@dataclass
class TimelineEvent:
    timestamp: str
    source: str
    kind: str
    message: str


def run_cmd(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, capture_output=True, text=True, check=False)


def psql_json_rows(sql: str) -> list[dict[str, Any]]:
    wrapped = f"SELECT COALESCE(json_agg(t), '[]'::json) FROM ({sql}) t;"
    res = run_cmd(
        [
            "docker", "exec", POSTGRES_CONTAINER,
            "psql", "-U", DB_USER, "-d", DB_NAME,
            "-t", "-A", "-c", wrapped,
        ]
    )
    if res.returncode != 0 or not res.stdout.strip():
        return []
    try:
        return json.loads(res.stdout.strip())
    except json.JSONDecodeError:
        return []


def is_uuid(value: str) -> bool:
    try:
        uuid.UUID(value)
        return True
    except ValueError:
        return False


def resolve_ids(identifier: str) -> tuple[str | None, str | None, dict[str, Any] | None]:
    if is_uuid(identifier):
        rows = psql_json_rows(
            f"SELECT id, trace_id, customer_name, customer_email, status, warehouse_status, "
            f"total_cents, tracking_number, failure_reason, created_at, updated_at "
            f"FROM orders WHERE id = '{identifier}'"
        )
        if rows:
            return rows[0]["id"], rows[0]["trace_id"], rows[0]

    # Try matching by trace_id
    safe = identifier.replace("'", "")
    rows = psql_json_rows(
        f"SELECT id, trace_id, customer_name, customer_email, status, warehouse_status, "
        f"total_cents, tracking_number, failure_reason, created_at, updated_at "
        f"FROM orders WHERE trace_id = '{safe}' ORDER BY created_at DESC LIMIT 1"
    )
    if rows:
        return rows[0]["id"], rows[0]["trace_id"], rows[0]
    return None, identifier, None


def collect_db_events(order_id: str | None, order_row: dict[str, Any] | None) -> list[TimelineEvent]:
    events: list[TimelineEvent] = []
    if not order_id or not order_row:
        return events

    events.append(
        TimelineEvent(
            timestamp=order_row["created_at"],
            source="postgres.orders",
            kind="STATE",
            message=f"Order created for {order_row['customer_email']} | status={order_row['status']} | total=${order_row['total_cents']/100:.2f}",
        )
    )

    for p in psql_json_rows(
        f"SELECT status, provider, provider_ref, failure_reason, processed_at "
        f"FROM payments WHERE order_id = '{order_id}'"
    ):
        extra = f"ref={p['provider_ref']}" if p.get("provider_ref") else f"reason={p.get('failure_reason')}"
        events.append(
            TimelineEvent(
                timestamp=p["processed_at"],
                source="postgres.payments",
                kind="PAYMENT",
                message=f"{p['provider']} -> {p['status']} ({extra})",
            )
        )

    for o in psql_json_rows(
        f"SELECT event_type, attempts, created_at, published_at, last_error "
        f"FROM outbox_events WHERE aggregate_id = '{order_id}' ORDER BY created_at"
    ):
        events.append(
            TimelineEvent(
                timestamp=o["created_at"],
                source="postgres.outbox",
                kind="ENQUEUE",
                message=f"Outbox row inserted: {o['event_type']}",
            )
        )
        if o.get("published_at"):
            events.append(
                TimelineEvent(
                    timestamp=o["published_at"],
                    source="postgres.outbox",
                    kind="PUBLISH",
                    message=f"Outbox published: {o['event_type']} (attempts={o['attempts']})",
                )
            )

    for inv in psql_json_rows(
        f"SELECT invoice_number, generated_at FROM invoices WHERE order_id = '{order_id}'"
    ):
        events.append(
            TimelineEvent(
                timestamp=inv["generated_at"],
                source="postgres.invoices",
                kind="INVOICE",
                message=f"Invoice generated: {inv['invoice_number']}",
            )
        )

    for n in psql_json_rows(
        f"SELECT channel, event_type, recipient, message, created_at "
        f"FROM notifications_log WHERE order_id = '{order_id}' ORDER BY created_at"
    ):
        events.append(
            TimelineEvent(
                timestamp=n["created_at"],
                source="postgres.notif",
                kind=n["channel"],
                message=f"{n['event_type']} -> {n['recipient']}: {n['message']}",
            )
        )

    return events


def collect_docker_logs(trace_id: str | None, order_id: str | None) -> list[TimelineEvent]:
    events: list[TimelineEvent] = []
    needles = [n for n in [trace_id, order_id] if n]
    if not needles:
        return events

    for container in LOG_CONTAINERS:
        res = run_cmd(["docker", "logs", "--tail", "500", container])
        combined = (res.stdout or "") + "\n" + (res.stderr or "")
        for line in combined.splitlines():
            line = line.strip()
            if not line or not any(n in line for n in needles):
                continue
            if line.startswith("{"):
                try:
                    doc = json.loads(line)
                    ts = doc.get("timestamp", "")
                    svc = doc.get("service", container)
                    lvl = doc.get("level", "INFO")
                    msg = doc.get("message", "")
                    events.append(TimelineEvent(timestamp=ts, source=f"log.{svc}", kind=lvl, message=msg))
                    continue
                except json.JSONDecodeError:
                    pass
    return events


def main() -> None:
    if len(sys.argv) < 2:
        print("Usage: python scripts/trace_order.py <trace_id_or_order_id>")
        sys.exit(1)

    identifier = sys.argv[1].strip()
    order_id, trace_id, order_row = resolve_ids(identifier)

    print("=" * 90)
    print("SY COMPANY — ORDER TRACE TIMELINE")
    print("=" * 90)
    print(f"Input ID  : {identifier}")
    print(f"Order ID  : {order_id or 'not found in orders table'}")
    print(f"Trace ID  : {trace_id or 'unknown'}")
    if order_row:
        print(f"Status    : {order_row['status']} (warehouse={order_row['warehouse_status']})")
    print("-" * 90)

    timeline = collect_db_events(order_id, order_row) + collect_docker_logs(trace_id, order_id)
    timeline.sort(key=lambda e: e.timestamp)

    if not timeline:
        print("No matching database rows or structured JSON logs found.")
        sys.exit(1)

    for ev in timeline:
        ts_short = ev.timestamp.replace("T", " ")[:23]
        print(f"{ts_short:<24} | {ev.source:<24} | {ev.kind:<8} | {ev.message}")
    print("=" * 90)
    print(f"Total timeline entries: {len(timeline)}")


if __name__ == "__main__":
    main()
