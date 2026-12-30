const STATUS_STEPS = ["PAID", "PACKED", "SHIPPED", "DELIVERED"];

function renderOrderCard(order) {
  const isCancelled = order.status === "CANCELLED";
  const currentIdx = STATUS_STEPS.indexOf(order.status);

  const stepperHtml = isCancelled
    ? `<div class="stepper"><div class="step cancelled">CANCELLED — ${order.failure_reason || "Payment Failed"}</div></div>`
    : `<div class="stepper">
        ${STATUS_STEPS.map((st, idx) => {
          const done = idx <= currentIdx;
          return `<div class="step ${done ? "done" : ""}">${done ? "✓ " : ""}${st}</div>`;
        }).join("")}
      </div>`;

  const itemsHtml = (order.items || [])
    .map(
      (i) => `<li><strong>${i.quantity}×</strong> ${i.product_name} (<span class="mono">${i.sku}</span>) — ${formatPrice(i.line_total_cents)}</li>`
    )
    .join("");

  const invoiceHtml = order.invoice
    ? `<details style="margin-top:10px;">
         <summary style="cursor:pointer;font-weight:600;color:#2563eb;">View Generated Invoice (${order.invoice.invoice_number})</summary>
         <pre class="invoice-box mono">${JSON.stringify(order.invoice.invoice_json, null, 2)}</pre>
       </details>`
    : `<p style="font-size:0.84rem;color:#6b7280;margin:8px 0 0;"><em>Invoice: ${isCancelled ? "N/A" : "Pending fulfillment-worker..."}</em></p>`;

  return `
    <div class="panel">
      <div style="display:flex;justify-content:space-between;align-items:flex-start;flex-wrap:wrap;gap:10px;">
        <div>
          <h3 style="margin:0;">Order <span class="mono">${order.id}</span></h3>
          <div style="font-size:0.85rem;color:#6b7280;">
            ${order.customer_name} (${order.customer_email}) · Placed ${new Date(order.created_at).toLocaleString()}
          </div>
        </div>
        <div style="text-align:right;">
          <div style="font-size:1.15rem;font-weight:800;">${formatPrice(order.total_cents)}</div>
          <div style="font-size:0.8rem;color:#6b7280;">Warehouse: <strong>${order.warehouse_status}</strong></div>
        </div>
      </div>

      ${stepperHtml}

      ${order.tracking_number ? `<p style="margin:6px 0;font-size:0.9rem;">Tracking Number: <strong class="mono">${order.tracking_number}</strong></p>` : ""}

      <ul style="margin:8px 0 0;padding-left:18px;font-size:0.9rem;">${itemsHtml}</ul>
      ${invoiceHtml}
    </div>
  `;
}

async function fetchOrders() {
  const orderId = document.getElementById("orderIdInput").value.trim();
  const email = document.getElementById("emailInput").value.trim();
  const container = document.getElementById("ordersList");

  try {
    let orders = [];
    if (orderId) {
      const res = await fetch(`${SY_CONFIG.ORDER_API}/orders/${encodeURIComponent(orderId)}`);
      if (!res.ok) throw new Error(`Order not found (${res.status})`);
      orders = [await res.json()];
    } else {
      const query = email ? `?email=${encodeURIComponent(email)}` : "?limit=20";
      const res = await fetch(`${SY_CONFIG.ORDER_API}/orders${query}`);
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      orders = await res.json();
    }

    if (!orders.length) {
      container.innerHTML = `<div class="panel empty-state">No orders found yet. Place an order from the <a href="index.html">storefront</a>!</div>`;
      return;
    }

    container.innerHTML = orders.map(renderOrderCard).join("");
  } catch (err) {
    container.innerHTML = `<div class="alert alert-error">${err.message}</div>`;
  }
}

document.addEventListener("DOMContentLoaded", () => {
  const params = new URLSearchParams(window.location.search);
  const queryOrderId = params.get("order_id");
  const lastEmail = localStorage.getItem("sy_last_email");

  if (queryOrderId) {
    document.getElementById("orderIdInput").value = queryOrderId;
  } else if (lastEmail) {
    document.getElementById("emailInput").value = lastEmail;
  }

  document.getElementById("lookupForm").addEventListener("submit", (e) => {
    e.preventDefault();
    fetchOrders();
  });

  document.getElementById("clearFilterBtn").addEventListener("click", () => {
    document.getElementById("orderIdInput").value = "";
    document.getElementById("emailInput").value = "";
    fetchOrders();
  });

  fetchOrders();
  setInterval(fetchOrders, 5000);
});
