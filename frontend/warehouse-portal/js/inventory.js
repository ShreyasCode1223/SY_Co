async function loadInventory() {
  const lowOnly = document.getElementById("lowStockToggle").checked;
  const tbody = document.getElementById("inventoryBody");
  const alertEl = document.getElementById("inventoryAlert");

  try {
    const res = await fetch(`${WH_CONFIG.WAREHOUSE_API}/warehouse/inventory?low_stock_only=${lowOnly}`);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const items = await res.json();

    if (!items.length) {
      tbody.innerHTML = `<tr><td colspan="6" class="empty-state">${lowOnly ? "All SKUs are healthy above low-stock thresholds!" : "No products found."}</td></tr>`;
      return;
    }

    tbody.innerHTML = items
      .map((p) => {
        const isLow = p.stock_quantity <= p.low_stock_threshold;
        const badge = p.stock_quantity === 0
          ? `<span class="badge badge-err">OUT OF STOCK</span>`
          : isLow
            ? `<span class="badge badge-warn">LOW STOCK</span>`
            : `<span class="badge badge-ok">HEALTHY</span>`;

        return `
          <tr>
            <td><span class="mono"><strong>${p.sku}</strong></span></td>
            <td><strong>${p.name}</strong><br/><span style="color:#64748b;font-size:0.8rem;">${p.category}</span></td>
            <td>${formatPrice(p.price_cents)}</td>
            <td><strong style="font-size:1.05rem;">${p.stock_quantity}</strong> <span style="color:#64748b;font-size:0.8rem;">(min ${p.low_stock_threshold})</span></td>
            <td>${badge}</td>
            <td>
              <div style="display:flex;gap:6px;align-items:center;">
                <input id="qty-${p.sku}" class="input" type="number" min="1" max="500" value="15" style="width:70px;" />
                <button class="btn btn-primary" onclick="restockSku('${p.sku}')">Restock</button>
              </div>
            </td>
          </tr>`;
      })
      .join("");
  } catch (err) {
    alertEl.innerHTML = `<div class="alert alert-err">Failed to load inventory: ${err.message}</div>`;
  }
}

async function restockSku(sku) {
  const alertEl = document.getElementById("inventoryAlert");
  const qtyInput = document.getElementById(`qty-${sku}`);
  const quantity = parseInt(qtyInput.value, 10);
  if (!quantity || quantity <= 0) return;

  try {
    const res = await fetch(`${WH_CONFIG.WAREHOUSE_API}/warehouse/inventory/restock`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ sku, quantity }),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || `HTTP ${res.status}`);

    alertEl.innerHTML = `
      <div class="alert alert-ok">
        Restocked <strong>${data.sku}</strong>: ${data.previous_stock} → <strong>${data.new_stock}</strong> (+${data.added_quantity}).
        Redis catalog cache invalidated: <strong>${data.cache_invalidated ? "YES" : "NO"}</strong>.
      </div>`;
    loadInventory();
  } catch (err) {
    alertEl.innerHTML = `<div class="alert alert-err">Restock failed: ${err.message}</div>`;
  }
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("lowStockToggle").addEventListener("change", loadInventory);
  document.getElementById("refreshBtn").addEventListener("click", loadInventory);
  loadInventory();
});
