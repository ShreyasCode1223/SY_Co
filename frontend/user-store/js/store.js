let allProducts = [];

async function loadProducts() {
  const category = document.getElementById("categoryFilter").value;
  const search = document.getElementById("searchInput").value.trim();
  const params = new URLSearchParams();
  if (category && category !== "all") params.set("category", category);
  if (search) params.set("search", search);

  const grid = document.getElementById("productGrid");
  const cacheBadge = document.getElementById("cacheBadge");

  try {
    const res = await fetch(`${SY_CONFIG.CATALOG_API}/products?${params.toString()}`);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const cacheStatus = res.headers.get("X-Cache") || "MISS";
    const data = await res.json();
    allProducts = data.items || [];

    cacheBadge.textContent = `Redis Cache: ${cacheStatus}`;
    cacheBadge.className = `pill ${cacheStatus === "HIT" ? "pill-hit" : "pill-miss"}`;

    renderProducts(allProducts);
  } catch (err) {
    grid.innerHTML = `<div class="alert alert-error">Failed to load catalog from ${SY_CONFIG.CATALOG_API}: ${err.message}. Make sure Docker Compose services are running.</div>`;
  }
}

function renderProducts(products) {
  const grid = document.getElementById("productGrid");
  if (!products.length) {
    grid.innerHTML = `<div class="empty-state">No products match your filter.</div>`;
    return;
  }

  grid.innerHTML = products
    .map((p) => {
      let stockPill = `<span class="pill pill-ok">${p.stock_quantity} in stock</span>`;
      if (p.stock_quantity === 0) {
        stockPill = `<span class="pill pill-out">Out of stock</span>`;
      } else if (p.stock_quantity <= p.low_stock_threshold) {
        stockPill = `<span class="pill pill-low">Only ${p.stock_quantity} left</span>`;
      }

      const fallbackImg = "https://via.placeholder.com/400x260?text=SY+Company";
      return `
        <article class="card">
          <img class="card-img" src="${p.image_url || fallbackImg}" alt="${p.name}" onerror="this.src='${fallbackImg}'" />
          <div class="card-body">
            <div class="card-meta">
              <span>${p.category} · <span class="mono">${p.sku}</span></span>
              ${stockPill}
            </div>
            <h3 class="card-title">${p.name}</h3>
            <p class="card-desc">${p.description}</p>
            <div class="card-footer">
              <span class="price">${formatPrice(p.price_cents)}</span>
              <button class="btn btn-primary" ${p.stock_quantity === 0 ? "disabled" : ""} data-sku="${p.sku}">
                ${p.stock_quantity === 0 ? "Sold Out" : "Add to Cart"}
              </button>
            </div>
          </div>
        </article>
      `;
    })
    .join("");

  grid.querySelectorAll("button[data-sku]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const prod = allProducts.find((item) => item.sku === btn.dataset.sku);
      if (prod) addToCart(prod);
    });
  });
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("refreshBtn").addEventListener("click", loadProducts);
  document.getElementById("categoryFilter").addEventListener("change", loadProducts);
  let debounce;
  document.getElementById("searchInput").addEventListener("input", () => {
    clearTimeout(debounce);
    debounce = setTimeout(loadProducts, 250);
  });
  loadProducts();
});
