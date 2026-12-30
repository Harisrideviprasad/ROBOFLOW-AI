# ROBOFLOW-AI

Autonomous Warehouse Shuttle Coordination & Congestion Solver — interactive side-by-side multi-agent simulator, PDF/image blueprint analyzer, real-time cloud backend (REST + SSE + SQLite), Admin & User dashboards, and grounded Help Chatbot.

## What's Inside

- **`ROBOFLOW-AI.html`** — Single-file frontend (HTML5, CSS3, Vanilla JS, Canvas 2D). Works both **online** (connected to `roboflow_server.py`) and **offline** (`file://`).
- **`roboflow_server.py`** — Zero-dependency Python 3.10+ backend (`ThreadingHTTPServer`, `sqlite3`, Server-Sent Events, PBKDF2-SHA256 authentication & RBAC).

## Quick Start

```bash
python roboflow_server.py
```

Open **`http://localhost:8080/`** in your browser.  
The SQLite database (`roboflow_cloud.db`) is automatically created and seeded on first startup.

### Direct Links
- Live Simulator (starting-line staging): `http://localhost:8080/?open=simulator`
- Cloud API & Multi-Site Panel: `http://localhost:8080/?open=cloud`
- User Login Portal: `http://localhost:8080/?portal=user`
- Admin Login Portal: `http://localhost:8080/?portal=admin`

### Demo Login Credentials (Local Testing)
| Portal | Email | Password |
| :--- | :--- | :--- |
| **User Dashboard** | `demo@clientwarehouse.io` | `User@2026` |
| **Admin Dashboard** | `admin@roboflow.ai` | `Admin@2026` |

## Key Features
1. **Side-by-Side Live Warehouse Simulator (`Mode A` vs `Mode C`)** — congestion-aware A*, space-time `(x, y, t)` reservations, deadlock recovery, battery-only pausing at charging docks, starting-line staging at `TICK 000`, and flash-sale order burst testing.
2. **Blueprint Builder & PDF / Document Analyzer** — import PDF, TXT, CSV, JSON, or PNG/JPG floor plans, detect narrow corridors, auto-recommend shuttles & chargers, and save shared blueprints to SQLite.
3. **300-Tick Deterministic Benchmark & CSV Export** — fair seeded comparison (`Mode A` vs `Mode C`) with automatic cloud history logging.
4. **Enterprise Cloud API & Live SSE Sync** — multi-warehouse sites, external WMS webhook order ingestion (`POST /api/orders/ingest`), real-time SSE push (`/api/stream`), and illustrative VDA 5050 command schema (`/api/schema/vda5050`).
5. **Admin & User Dashboards** — prototype telemetry, e-commerce partner registry (`DEMO` placeholder entries clearly labeled), user management, revenue analytics, and subscription management.
6. **Top-Corner `Get Help` Chatbot** — knowledge-based assistant backed by `POST /api/help/chat` with live SQLite context (plus offline fallback).

## Proposed Pricing (INR — Demo Billing Mode)

| Plan | Robots Included | Monthly | Quarterly (5% off) | Annual (2 months free) |
| :--- | :---: | :---: | :---: | :---: |
| **Starter** | Up to 30 | ₹36,000 | ₹1,02,600 | ₹3,60,000 |
| **Growth** | Up to 60 | ₹72,000 | ₹2,05,200 | ₹7,20,000 |
| **Enterprise** | Up to 80 | ₹1,20,000 | ₹3,42,000 | ₹12,00,000 |

- **One-time fees:** 8-week pilot `₹1,50,000` · Warehouse mapping `₹75,000` · Integration `₹2,50,000` (fleets above 80 robots: custom quote).
- *All prices, partner entries, and revenue figures are proposed estimates in Demo Billing Mode; no real payment has been received.*

## Deploy to Vercel
This repository includes `vercel.json`, `.vercelignore`, and `api/index.py`:
- **`/`** and **`/index.html`** rewrite directly to `ROBOFLOW-AI.html` (served as a static page from Vercel's CDN).
- **`/api/*`** routes to the zero-dependency Python serverless function in `api/index.py` (wrapping `roboflow_server.py`).
- On Vercel, SQLite automatically runs in writable **`/tmp/roboflow_cloud.db`** (seeded from `roboflow_cloud.db` on cold start). Note that `/tmp` storage is ephemeral and resets across cold starts, and SSE streaming degrades cleanly to single-response REST mode.
- The unrelated local `server.js` file is excluded from Vercel builds via `.vercelignore`.

## Optional Environment Variables
- `ROBOFLOW_HOST` (default `0.0.0.0`)
- `ROBOFLOW_PORT` (default `8080`)
- `ROBOFLOW_API_KEY` (optional write protection via `X-API-Key` or `Authorization: Bearer`)
