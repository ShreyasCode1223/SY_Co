function renderCart() {
  const cart = getCart();
  const tbody = document.getElementById("cartItemsBody");
  const totalEl = document.getElementById("cartTotal");
  const submitBtn = document.getElementById("checkoutBtn");

  if (!cart.length) {
    tbody.innerHTML = `<tr><td colspan="5" class="empty-state">Your cart is empty. <a href="index.html">Browse products</a>.</td></tr>`;
    totalEl.textContent = "$0.00";
    submitBtn.disabled = true;
    return;
  }

  let total = 0;
  tbody.innerHTML = cart
    .map((item, idx) => {
      const lineTotal = item.price_cents * item.quantity;
      total += lineTotal;
      return `
        <tr>
          <td>
            <strong>${item.name}</strong><br />
            <span class="mono" style="color:#6b7280">${item.sku}</span>
          </td>
          <td>${formatPrice(item.price_cents)}</td>
          <td>
            <div style="display:flex;align-items:center;gap:6px;">
              <button class="btn btn-ghost" style="padding:3px 9px;" onclick="changeQty(${idx}, -1)">-</button>
              <strong>${item.quantity}</strong>
              <button class="btn btn-ghost" style="padding:3px 9px;" onclick="changeQty(${idx}, 1)">+</button>
            </div>
          </td>
          <td><strong>${formatPrice(lineTotal)}</strong></td>
          <td><button class="btn btn-danger" style="padding:4px 9px;" onclick="removeItem(${idx})">Remove</button></td>
        </tr>
      `;
    })
    .join("");

  totalEl.textContent = formatPrice(total);
  submitBtn.disabled = false;
}

function changeQty(idx, delta) {
  const cart = getCart();
  if (!cart[idx]) return;
  cart[idx].quantity += delta;
  if (cart[idx].quantity <= 0) cart.splice(idx, 1);
  saveCart(cart);
  renderCart();
}

function removeItem(idx) {
  const cart = getCart();
  cart.splice(idx, 1);
  saveCart(cart);
  renderCart();
}

async function handleCheckout(event) {
  event.preventDefault();
  const cart = getCart();
  if (!cart.length) return;

  const feedback = document.getElementById("checkoutFeedback");
  const submitBtn = document.getElementById("checkoutBtn");
  const idemKey = document.getElementById("idempotencyKey").value.trim() || generateIdempotencyKey();
  const mockOutcome = document.getElementById("paymentMode").value;

  const payload = {
    customer_name: document.getElementById("customerName").value.trim(),
    customer_email: document.getElementById("customerEmail").value.trim(),
    shipping_address: document.getElementById("shippingAddress").value.trim(),
    items: cart.map((i) => ({ sku: i.sku, quantity: i.quantity })),
    mock_payment_outcome: mockOutcome === "auto" ? null : mockOutcome,
  };

  submitBtn.disabled = true;
  submitBtn.textContent = "Processing Payment...";
  feedback.innerHTML = `<div class="alert alert-info">Waiting synchronously for inventory lock & mock payment check...</div>`;

  try {
    const res = await fetch(`${SY_CONFIG.ORDER_API}/orders`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Idempotency-Key": idemKey,
      },
      body: JSON.stringify(payload),
    });

    const data = await res.json();
    const isReplay = res.headers.get("X-Idempotent-Replay") === "true";

    if (res.status === 201) {
      localStorage.setItem("sy_last_email", payload.customer_email);
      localStorage.setItem("sy_last_order_id", data.id);
      saveCart([]);
      renderCart();
      feedback.innerHTML = `
        <div class="alert alert-success">
          <strong>Payment Succeeded (201 Created)${isReplay ? " — Idempotent Replay" : ""}!</strong><br/>
          Order ID: <span class="mono">${data.id}</span><br/>
          Total Charged: <strong>${formatPrice(data.total_cents)}</strong> · Status: <strong>${data.status}</strong><br/>
          Outbox event <span class="mono">order.paid</span> committed atomically.<br/>
          <a href="orders.html?order_id=${data.id}">Track live order status →</a>
        </div>
      `;
      document.getElementById("idempotencyKey").value = generateIdempotencyKey();
    } else if (res.status === 402) {
      feedback.innerHTML = `
        <div class="alert alert-error">
          <strong>Payment Failed (402 Payment Required)${isReplay ? " — Idempotent Replay" : ""}</strong><br/>
          Order ID: <span class="mono">${data.id}</span> · Status: <strong>${data.status}</strong><br/>
          Reason: ${data.failure_reason || "Payment declined"}<br/>
          <em>Inventory has been automatically restored. You can retry with a new Idempotency Key.</em>
        </div>
      `;
      document.getElementById("idempotencyKey").value = generateIdempotencyKey();
    } else {
      feedback.innerHTML = `<div class="alert alert-error"><strong>Checkout Error (${res.status}):</strong> ${data.detail || JSON.stringify(data)}</div>`;
    }
  } catch (err) {
    feedback.innerHTML = `<div class="alert alert-error">Network error calling ${SY_CONFIG.ORDER_API}: ${err.message}</div>`;
  } finally {
    submitBtn.disabled = getCart().length === 0;
    submitBtn.textContent = "Place Order & Pay";
  }
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("idempotencyKey").value = generateIdempotencyKey();
  const savedEmail = localStorage.getItem("sy_last_email");
  if (savedEmail) document.getElementById("customerEmail").value = savedEmail;
  document.getElementById("checkoutForm").addEventListener("submit", handleCheckout);
  document.getElementById("regenKeyBtn").addEventListener("click", () => {
    document.getElementById("idempotencyKey").value = generateIdempotencyKey();
  });
  renderCart();
});
