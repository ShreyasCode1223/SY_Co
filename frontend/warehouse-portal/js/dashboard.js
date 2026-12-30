async function loadDashboard() {
  const banner = document.getElementById("statusBanner");
  try {
    const [healthRes, invRes, ordersRes, notifRes] = await Promise.all([
      fetch(`${WH_CONFIG.WAREHOUSE_API}/warehouse/pipeline/health`),
      fetch(`${WH_CONFIG.WAREHOUSE_API}/warehouse/inventory?low_stock_only=true`),
      fetch(`${WH_CONFIG.WAREHOUSE_API}/warehouse/orders?status=ACTIVE&limit=10`),
      fetch(`${WH_CONFIG.WAREHOUSE_API}/warehouse/notifications?limit=10`),
    ]);

    if (!healthRes.ok) throw new Error(`Pipeline API HTTP ${healthRes.status}`);
    const health = await healthRes.json();
    const lowStock = await invRes.json();
    const activeOrders = await ordersRes.json();
    const notifications = await notifRes.json();

    banner.innerHTML = "";
    document.getElementById("kpiActiveOrders").textContent = activeOrders.length;
    document.getElementById("kpiLowStock").textContent = lowStock.length;
    document.getElementById("kpiOutboxPending").textContent = health.outbox_pending;
    document.getElementById("kpiStreamLen").textContent = health.orders_stream_length;
    document.getElementById("kpiDlq").textContent = health.dlq_stream_length;
    document.getElementById("kpiInvoices").textContent = health.invoices_generated;
    document.getElementById("kpiNotifs").textContent = health.notifications_sent;
    document.getElementById("kpiLag").textContent = `F:${health.fulfillment_group_lag ?? 0} / N:${health.notification_group_lag ?? 0}`;

    // Outbox events table
    const outboxBody = document.getElementById("outboxTableBody");
    if (!health.recent_outbox_events.length) {
      outboxBody.innerHTML = `<tr><td colspan="4" class="empty-state">No outbox events yet.</td></tr>`;
    } else {
      outboxBody.innerHTML = health.recent_outbox_events
        .map(
          (e) => `
          <tr>
            <td><span class="mono">${e.event_type}</span></td>
            <td><span class="mono">${String(e.aggregate_id).slice(0, 8)}...</span></td>
            <td>${e.published_at ? '<span class="badge badge-ok">PUBLISHED</span>' : '<span class="badge badge-warn">PENDING</span>'}</td>
            <td>${new Date(e.created_at).toLocaleTimeString()}</td>
          </tr>`
        )
        .join("");
    }

    // Notifications table
    const notifBody = document.getElementById("notifTableBody");
    if (!notifications.length) {
      notifBody.innerHTML = `<tr><td colspan="3" class="empty-state">No notifications sent yet.</td></tr>`;
    } else {
      notifBody.innerHTML = notifications
        .map(
          (n) => `
          <tr>
            <td><span class="badge ${n.channel === "EMAIL" ? "badge-info" : "badge-neutral"}">${n.channel}</span></td>
            <td>${n.event_type}<br/><span style="color:#64748b;font-size:0.8rem;">${n.recipient}</span></td>
            <td style="font-size:0.82rem;">${n.message}</td>
          </tr>`
        )
        .join("");
    }

    // DLQ section
    const dlqBody = document.getElementById("dlqContainer");
    if (!health.recent_dlq_messages.length) {
      dlqBody.innerHTML = `<div style="color:#059669;font-size:0.9rem;">✓ Dead-letter queue <span class="mono">dlq:orders</span> is empty.</div>`;
    } else {
      dlqBody.innerHTML = `<pre class="mono" style="background:#fef2f2;padding:12px;border-radius:8px;overflow:auto;">${JSON.stringify(health.recent_dlq_messages, null, 2)}</pre>`;
    }

    document.getElementById("lastUpdated").textContent = `Updated ${new Date().toLocaleTimeString()}`;
  } catch (err) {
    banner.innerHTML = `<div class="alert alert-err">Cannot reach Warehouse Service (${WH_CONFIG.WAREHOUSE_API}): ${err.message}</div>`;
  }
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("refreshBtn").addEventListener("click", loadDashboard);
  loadDashboard();
  setInterval(loadDashboard, 4000);
});
