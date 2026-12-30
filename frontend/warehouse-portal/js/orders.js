const NEXT_ACTION = {
  PAID: { status: "PACKED", label: "Mark PACKED", cls: "btn-primary" },
  PACKED: { status: "SHIPPED", label: "Mark SHIPPED", cls: "btn-ok" },
  SHIPPED: { status: "DELIVERED", label: "Mark DELIVERED", cls: "btn-ok" },
};

async function loadWarehouseOrders() {
  const filter = document.getElementById("statusFilter").value;
  const tbody = document.getElementById("ordersBody");
  const alertEl = document.getElementById("ordersAlert");

  try {
    const res = await fetch(`${WH_CONFIG.WAREHOUSE_API}/warehouse/orders?status=${encodeURIComponent(filter)}&limit=50`);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const orders = await res.json();

    if (!orders.length) {
      tbody.innerHTML = `<tr><td colspan="6" class="empty-state">No orders found for filter "${filter}".</td></tr>`;
      return;
    }

    tbody.innerHTML = orders
      .map((o) => {
        const itemsSummary = (o.items || []).map((i) => `${i.quantity}× ${i.sku}`).join(", ");
        const next = NEXT_ACTION[o.status];
        const actionHtml = next
          ? `<button class="btn ${next.cls}" onclick="advanceOrder('${o.id}', '${next.status}')">${next.label}</button>`
          : `<span style="color:#64748b;font-size:0.82rem;">—</span>`;

        return `
          <tr>
            <td>
              <span class="mono"><strong>${String(o.id).slice(0, 8).toUpperCase()}</strong></span><br/>
              <span style="color:#64748b;font-size:0.78rem;">${new Date(o.created_at).toLocaleString()}</span>
            </td>
            <td><strong>${o.customer_name}</strong><br/><span style="color:#64748b;font-size:0.8rem;">${o.customer_email}</span></td>
            <td><span class="mono" style="font-size:0.8rem;">${itemsSummary}</span><br/><strong>${formatPrice(o.total_cents)}</strong></td>
            <td>${statusBadge(o.status)} ${o.tracking_number ? `<br/><span class="mono" style="font-size:0.75rem;">${o.tracking_number}</span>` : ""}</td>
            <td>${statusBadge(o.warehouse_status)}${o.invoice ? `<br/><span class="mono" style="font-size:0.74rem;color:#059669;">${o.invoice.invoice_number}</span>` : ""}</td>
            <td>${actionHtml}</td>
          </tr>`;
      })
      .join("");
  } catch (err) {
    alertEl.innerHTML = `<div class="alert alert-err">Failed to load orders: ${err.message}</div>`;
  }
}

async function advanceOrder(orderId, targetStatus) {
  const alertEl = document.getElementById("ordersAlert");
  try {
    const res = await fetch(`${WH_CONFIG.WAREHOUSE_API}/warehouse/orders/${orderId}/status`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ status: targetStatus }),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || `HTTP ${res.status}`);

    alertEl.innerHTML = `
      <div class="alert alert-ok">
        Order <span class="mono">${String(orderId).slice(0, 8).toUpperCase()}</span> transitioned to <strong>${data.status}</strong>.
        Outbox event <span class="mono">order.${targetStatus.toLowerCase()}</span> queued for customer notification.
      </div>`;
    loadWarehouseOrders();
  } catch (err) {
    alertEl.innerHTML = `<div class="alert alert-err">Transition failed: ${err.message}</div>`;
  }
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("statusFilter").addEventListener("change", loadWarehouseOrders);
  document.getElementById("refreshBtn").addEventListener("click", loadWarehouseOrders);
  loadWarehouseOrders();
  setInterval(loadWarehouseOrders, 5000);
});
