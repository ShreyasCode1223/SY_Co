const WH_CONFIG = {
  WAREHOUSE_API: "http://localhost:8003",
};

function formatPrice(cents) {
  return `$${(Number(cents || 0) / 100).toFixed(2)}`;
}

function statusBadge(status) {
  const map = {
    PAID: "badge-info",
    PACKED: "badge-warn",
    SHIPPED: "badge-ok",
    DELIVERED: "badge-ok",
    CANCELLED: "badge-err",
    PENDING_PAYMENT: "badge-neutral",
    QUEUED: "badge-info",
    NOT_QUEUED: "badge-neutral",
  };
  return `<span class="badge ${map[status] || "badge-neutral"}">${status}</span>`;
}
