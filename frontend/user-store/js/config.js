const SY_CONFIG = {
  CATALOG_API: "http://localhost:8001",
  ORDER_API: "http://localhost:8002",
  CART_KEY: "sy_company_cart_v1",
};

function formatPrice(cents) {
  return `$${(Number(cents || 0) / 100).toFixed(2)}`;
}

function getCart() {
  try {
    return JSON.parse(localStorage.getItem(SY_CONFIG.CART_KEY) || "[]");
  } catch {
    return [];
  }
}

function saveCart(cart) {
  localStorage.setItem(SY_CONFIG.CART_KEY, JSON.stringify(cart));
  updateCartBadge();
}

function addToCart(product) {
  const cart = getCart();
  const existing = cart.find((item) => item.sku === product.sku);
  if (existing) {
    existing.quantity = Math.min(existing.quantity + 1, product.stock_quantity);
  } else {
    cart.push({
      sku: product.sku,
      name: product.name,
      price_cents: product.price_cents,
      image_url: product.image_url,
      quantity: 1,
      max_stock: product.stock_quantity,
    });
  }
  saveCart(cart);
  showToast(`Added "${product.name}" to cart`);
}

function updateCartBadge() {
  const count = getCart().reduce((sum, item) => sum + item.quantity, 0);
  document.querySelectorAll(".cart-badge").forEach((el) => {
    el.textContent = count;
  });
}

function showToast(msg) {
  let toast = document.getElementById("sy-toast");
  if (!toast) {
    toast = document.createElement("div");
    toast.id = "sy-toast";
    toast.className = "toast";
    document.body.appendChild(toast);
  }
  toast.textContent = msg;
  toast.style.display = "block";
  clearTimeout(window.__syToastTimer);
  window.__syToastTimer = setTimeout(() => {
    toast.style.display = "none";
  }, 2400);
}

function generateIdempotencyKey() {
  if (crypto && crypto.randomUUID) return crypto.randomUUID();
  return `idem-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

document.addEventListener("DOMContentLoaded", updateCartBadge);
