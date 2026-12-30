# SY Company

A local, production-style automated e-commerce platform built for educational purposes with **FastAPI**, **PostgreSQL**, **Redis (Cache + Streams)**, **Docker Compose**, and lightweight multi-page **HTML/CSS/JS** frontends.

See [docs/DESIGN.md](docs/DESIGN.md) for the full architecture diagram, checkout state machine, transactional outbox flow, and DLQ retry policy.

## Quickstart (Windows + VS Code + Docker Desktop)

```powershell
cd sy-company
Copy-Item .env.example .env
docker compose up --build
```

### URLs
- **Customer Storefront (`user-store`):** http://localhost:3000
- **Warehouse Operations Portal (`warehouse-portal`):** http://localhost:3001
- **Catalog Service Docs:** http://localhost:8001/docs
- **Order Service Docs:** http://localhost:8002/docs
- **Warehouse Service Docs:** http://localhost:8003/docs

### Run the Concurrency / Race-Condition Load Test
```powershell
pip install httpx
python scripts/load_test.py --sku SY-HOM-003 --buyers 12 --qty 1
```
