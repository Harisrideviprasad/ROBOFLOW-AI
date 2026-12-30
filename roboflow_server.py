#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ROBOFLOW-AI Cloud Coordination Backend (Zero external dependencies — Python 3.10+ stdlib)

Provides:
- Static hosting for ROBOFLOW-AI.html at http://localhost:8080/
- Real SQLite persistent storage (roboflow_cloud.db): multi-site warehouses,
  shared blueprints, ingested WMS orders, and A/B benchmark run history.
- REST API:
    GET    /api/health
    GET    /api/sites
    POST   /api/sites
    GET    /api/blueprints
    POST   /api/blueprints
    DELETE /api/blueprints/<id>
    GET    /api/orders
    POST   /api/orders/ingest          (WMS / e-commerce webhook endpoint)
    GET    /api/benchmarks
    POST   /api/benchmarks
    GET    /api/benchmarks/export.csv
    GET    /api/stream                 (Real Server-Sent Events live push stream)
- Optional simple Bearer token check if ROBOFLOW_API_KEY env var is set.
- Serves cleanly with CORS enabled for integration testing.

Run:  python roboflow_server.py
Open: http://localhost:8080/
"""

import csv
import hashlib
import hmac
import io
import secrets
import json
import os
import queue
import shutil
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HTML_FILE = os.path.join(BASE_DIR, "ROBOFLOW-AI.html")
IS_SERVERLESS = bool(os.environ.get("VERCEL") or os.environ.get("AWS_LAMBDA_FUNCTION_NAME"))
SEED_DB_FILE = os.path.join(BASE_DIR, "roboflow_cloud.db")
DB_FILE = os.environ.get("ROBOFLOW_DB_PATH") or (
    os.path.join("/tmp", "roboflow_cloud.db") if IS_SERVERLESS else SEED_DB_FILE
)
HOST = os.environ.get("ROBOFLOW_HOST", "0.0.0.0")
PORT = int(os.environ.get("ROBOFLOW_PORT", "8080"))
API_KEY = os.environ.get("ROBOFLOW_API_KEY", "").strip()
START_TIME = time.time()

# ---------------------------------------------------------------------------
# SSE Broadcaster (Real-time push to all connected browser tabs)
# ---------------------------------------------------------------------------
_sse_lock = threading.Lock()
_sse_clients = []

def broadcast_event(event_name, payload):
    data = json.dumps(payload, separators=(",", ":"))
    msg = f"event: {event_name}\ndata: {data}\n\n".encode("utf-8")
    with _sse_lock:
        dead = []
        for q in _sse_clients:
            try:
                q.put_nowait(msg)
            except Exception:
                dead.append(q)
        for q in dead:
            if q in _sse_clients:
                _sse_clients.remove(q)

# ---------------------------------------------------------------------------
# SQLite Persistent Multi-Tenant Database
# ---------------------------------------------------------------------------
_db_lock = threading.Lock()

def utc_now_dt():
    return datetime.now(timezone.utc)

def utc_now():
    return utc_now_dt().strftime("%Y-%m-%d %H:%M:%S UTC")

def fmt_dt(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S UTC")

def parse_dt(s):
    if not s:
        return None
    try:
        return datetime.strptime(s, "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
    except Exception:
        return None

def hash_password(password, salt_hex=None):
    if not salt_hex:
        salt_hex = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt_hex), 120_000)
    return dk.hex(), salt_hex

def verify_password(password, expected_hash, salt_hex):
    dk_hex, _ = hash_password(password, salt_hex)
    return hmac.compare_digest(dk_hex, expected_hash)

def parse_int(val, default, lo=None, hi=None, field="value"):
    if val is None or (isinstance(val, str) and not val.strip()):
        n = default
    elif isinstance(val, bool):
        raise ValueError(f"Invalid integer for '{field}'")
    else:
        try:
            n = int(val)
        except (TypeError, ValueError):
            raise ValueError(f"Invalid integer for '{field}'")
    if lo is not None:
        n = max(lo, n)
    if hi is not None:
        n = min(hi, n)
    return n

# Subscription Plans Catalog (Matches Revenue PDF exactly — proposed estimates, no free trial)
PLAN_CATALOG = [
    {
        "id": "starter",
        "name": "Starter",
        "tagline": "Route coordination, deadlock recovery, and live dashboard for compact fleets.",
        "robots_label": "Up to 30 robots",
        "monthly_inr": 36000,
        "quarterly_inr": 102600,
        "quarterly_monthly_inr": 34200,
        "annual_inr": 360000,
        "annual_monthly_inr": 30000,
        # Compat aliases for older clients
        "monthly_usd": 36000,
        "annual_monthly_usd": 30000,
        "annual_total_usd": 360000,
        "shuttle_limit": 30,
        "site_limit": 1,
        "blueprint_limit": 5,
        "badge": "UP TO 30 ROBOTS",
        "features": [
            "Up to 30 robots / shuttles included",
            "Route coordination (congestion-aware A*)",
            "Deadlock detection & automatic recovery",
            "Live warehouse dashboard",
            "300-tick benchmark & CSV export",
        ],
        "locked_features": [
            "Dynamic task allocation & battery/charger scheduling",
            "Multiple sites, custom connectors & priority support",
        ],
    },
    {
        "id": "growth",
        "name": "Growth",
        "tagline": "Full coordination with task allocation, battery, and charger scheduling.",
        "robots_label": "Up to 60 robots",
        "monthly_inr": 72000,
        "quarterly_inr": 205200,
        "quarterly_monthly_inr": 68400,
        "annual_inr": 720000,
        "annual_monthly_inr": 60000,
        "monthly_usd": 72000,
        "annual_monthly_usd": 60000,
        "annual_total_usd": 720000,
        "shuttle_limit": 60,
        "site_limit": 3,
        "blueprint_limit": 25,
        "badge": "RECOMMENDED • UP TO 60",
        "features": [
            "Everything in Starter",
            "Up to 60 robots / shuttles included",
            "Dynamic task allocation",
            "Battery & charger dock scheduling",
            "Cloud blueprint library & WMS order webhooks",
        ],
        "locked_features": [
            "Multiple sites, custom connectors & priority support",
        ],
    },
    {
        "id": "enterprise",
        "name": "Enterprise",
        "tagline": "Multi-site distribution hubs with custom connectors and priority support.",
        "robots_label": "Up to 80 robots",
        "monthly_inr": 120000,
        "quarterly_inr": 342000,
        "quarterly_monthly_inr": 114000,
        "annual_inr": 1200000,
        "annual_monthly_inr": 100000,
        "monthly_usd": 120000,
        "annual_monthly_usd": 100000,
        "annual_total_usd": 1200000,
        "shuttle_limit": 80,
        "site_limit": 10,
        "blueprint_limit": 999,
        "badge": "UP TO 80 ROBOTS",
        "features": [
            "Everything in Growth",
            "Up to 80 robots / shuttles included",
            "Multiple warehouse sites & live SSE sync",
            "Custom connectors (WMS / ERP / VDA 5050)",
            "Priority support & custom quote above 80 robots",
        ],
        "locked_features": [],
    },
]
PLAN_MAP = {p["id"]: p for p in PLAN_CATALOG}

ONE_TIME_FEES = [
    {"id": "pilot_8wk", "name": "8-Week Pilot", "price_inr": 150000, "desc": "Simulation-based test on your layout & orders, baseline report, live dashboard, comparison results & final plan review."},
    {"id": "mapping", "name": "Warehouse Mapping", "price_inr": 75000, "desc": "One-time layout mapping and aisle/rack/charger digitization charged separately if continuing after pilot."},
    {"id": "integration", "name": "System Integration", "price_inr": 250000, "desc": "Connecting ROBOFLOW-AI to existing WMS, ERP, and robot control systems."},
]
ONETIME_MAP = {x["id"]: x for x in ONE_TIME_FEES}

PILOT_PLAN_WEEKS = [
    {"weeks": "1–2", "work": "Collect warehouse layout and order data; agree success measures", "output": "Signed pilot plan"},
    {"weeks": "3–4", "work": "Build the simulation and record the current-method baseline", "output": "Baseline report"},
    {"weeks": "5–6", "work": "Run ROBOFLOW-AI on the same orders, including busy periods", "output": "Live dashboard"},
    {"weeks": "7", "work": "Compare deadlocks, order time, station idle time and charger waiting", "output": "Comparison results"},
    {"weeks": "8", "work": "Final review and plan recommendation", "output": "Choice of Starter, Growth or Enterprise"},
]

EXAMPLE_REVENUE = {
    "note": "Proposed example annual revenue model from PDF estimates — no money has been received.",
    "rows": [
        {"source": "Paid pilots", "calc": "2 × ₹1,50,000", "amount_inr": 300000},
        {"source": "Starter licences", "calc": "2 × ₹3,60,000", "amount_inr": 720000},
        {"source": "Growth licences", "calc": "2 × ₹7,20,000", "amount_inr": 1440000},
        {"source": "Enterprise licence", "calc": "1 × ₹12,00,000", "amount_inr": 1200000},
        {"source": "Integrations", "calc": "2 × ₹2,50,000", "amount_inr": 500000},
        {"source": "Warehouse mappings", "calc": "4 × ₹75,000", "amount_inr": 300000},
    ],
    "licences_total_inr": 3360000,
    "onetime_total_inr": 1100000,
    "grand_total_inr": 4460000,
    "flow": "Warehouse or logistics company pays → ROBOFLOW-AI receives revenue (pilots, subscriptions, integrations, mapping) → expenses (development, cloud, maintenance, marketing, operations) → Revenue − Expenses = Profit or Loss.",
}

def plan_monthly_eq(plan_obj, cycle):
    if not plan_obj:
        return 0
    if cycle == "annual":
        return plan_obj["annual_monthly_inr"]
    if cycle == "quarterly":
        return plan_obj["quarterly_monthly_inr"]
    if cycle == "monthly":
        return plan_obj["monthly_inr"]
    return 0

def plan_cycle_total(plan_obj, cycle):
    if not plan_obj:
        return 0
    if cycle == "annual":
        return plan_obj["annual_inr"]
    if cycle == "quarterly":
        return plan_obj["quarterly_inr"]
    return plan_obj["monthly_inr"]

def serialize_user(row):
    d = dict(row)
    d.pop("password_hash", None)
    d.pop("salt", None)
    now = utc_now_dt()
    pid = d.get("plan_id") or "none"
    cyc = d.get("billing_cycle") or "demo"
    if pid in PLAN_MAP:
        plan = PLAN_MAP[pid]
        d["plan_name"] = plan["name"]
        d["plan_badge"] = plan["badge"]
        d["robots_label"] = plan["robots_label"]
        d["features"] = plan["features"]
        d["locked_features"] = plan["locked_features"]
        d["blueprint_limit"] = plan["blueprint_limit"]
    else:
        d["plan_name"] = "Enquiry & Demo"
        d["plan_badge"] = "DEMO • SELECT PLAN"
        d["robots_label"] = "Demo simulation"
        d["features"] = [
            "Free enquiry & live warehouse demo simulation",
            "Upload & analyze PDF / image floor plans",
            "300-tick benchmark & CSV comparison",
        ]
        d["locked_features"] = [
            "Starter licence (up to 30 robots — ₹36,000/mo)",
            "Growth licence (up to 60 robots — ₹72,000/mo)",
            "Enterprise licence (up to 80 robots — ₹1,20,000/mo)",
        ]
        d["blueprint_limit"] = 3
    plan_end = parse_dt(d.get("plan_expires_at"))
    if cyc in ("monthly", "quarterly", "annual") and plan_end:
        rem = (plan_end - now).total_seconds() / 86400.0
        d["days_remaining"] = max(0, int(rem + 0.999)) if rem > 0 else 0
        d["is_expired"] = rem <= 0
    else:
        d["days_remaining"] = 0
        d["is_expired"] = False
    return d

def get_conn():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with _db_lock:
        db_dir = os.path.dirname(DB_FILE)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        if IS_SERVERLESS and DB_FILE != SEED_DB_FILE and not os.path.exists(DB_FILE) and os.path.exists(SEED_DB_FILE):
            try:
                shutil.copy2(SEED_DB_FILE, DB_FILE)
            except OSError:
                pass
        conn = get_conn()
        cur = conn.cursor()
        cur.executescript("""
            CREATE TABLE IF NOT EXISTS sites (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                region TEXT NOT NULL,
                map_preset TEXT NOT NULL,
                shuttle_count INTEGER NOT NULL DEFAULT 12,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS blueprints (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                site_id TEXT,
                width INTEGER NOT NULL,
                height INTEGER NOT NULL,
                grid_json TEXT NOT NULL,
                narrow_cells INTEGER DEFAULT 0,
                chargers INTEGER DEFAULT 0,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS wms_orders (
                id TEXT PRIMARY KEY,
                site_id TEXT NOT NULL,
                source TEXT NOT NULL,
                priority TEXT NOT NULL,
                order_count INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS benchmarks (
                id TEXT PRIMARY KEY,
                site_id TEXT,
                map_name TEXT NOT NULL,
                bots INTEGER NOT NULL,
                seed INTEGER NOT NULL,
                ticks INTEGER NOT NULL,
                deadlocks_a INTEGER NOT NULL,
                deadlocks_c INTEGER NOT NULL,
                completed_a INTEGER NOT NULL,
                completed_c INTEGER NOT NULL,
                idle_pct_a TEXT,
                idle_pct_c TEXT,
                cycle_a TEXT,
                cycle_c TEXT,
                charger_wait_a INTEGER DEFAULT 0,
                charger_wait_c INTEGER DEFAULT 0,
                recoveries_c INTEGER DEFAULT 0,
                created_at TEXT NOT NULL
            );
        """)
        # Seed 3 default enterprise demo sites only if empty
        if cur.execute("SELECT COUNT(*) FROM sites").fetchone()[0] == 0:
            now = utc_now()
            defaults = [
                ("site-hyd-01", "Fulfillment Hub Alpha", "AP-South-1", "classic", 12, now),
                ("site-blr-02", "Flash-Sale Mega Center", "AP-South-2", "dense", 14, now),
                ("site-bom-03", "Express Cross-Dock", "AP-West-1", "dualloop", 12, now),
            ]
            cur.executemany(
                "INSERT INTO sites (id, name, region, map_preset, shuttle_count, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                defaults
            )
        # Auth, Multi-Tenant Users, Partners & Billing Tables
        cur.executescript("""
            CREATE TABLE IF NOT EXISTS users (
                id TEXT PRIMARY KEY,
                email TEXT UNIQUE NOT NULL,
                full_name TEXT NOT NULL,
                company_name TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'user',
                password_hash TEXT NOT NULL,
                salt TEXT NOT NULL,
                plan_id TEXT NOT NULL DEFAULT 'trial',
                billing_cycle TEXT NOT NULL DEFAULT 'trial',
                trial_started_at TEXT,
                trial_ends_at TEXT,
                plan_started_at TEXT,
                plan_expires_at TEXT,
                shuttle_limit INTEGER NOT NULL DEFAULT 14,
                site_limit INTEGER NOT NULL DEFAULT 2,
                status TEXT NOT NULL DEFAULT 'active',
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sessions (
                token TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                role TEXT NOT NULL,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS partners (
                id TEXT PRIMARY KEY,
                company_name TEXT NOT NULL,
                contact_name TEXT,
                contact_email TEXT,
                region TEXT NOT NULL,
                warehouse_count INTEGER NOT NULL DEFAULT 1,
                active_shuttles INTEGER NOT NULL DEFAULT 12,
                plan_id TEXT NOT NULL DEFAULT 'trial',
                billing_cycle TEXT NOT NULL DEFAULT 'monthly',
                monthly_value_usd INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'active',
                notes TEXT,
                is_demo INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS billing_events (
                id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                action TEXT NOT NULL,
                plan_id TEXT NOT NULL,
                billing_cycle TEXT NOT NULL,
                amount_usd INTEGER NOT NULL DEFAULT 0,
                note TEXT,
                created_at TEXT NOT NULL
            );
        """)
        now_dt = utc_now_dt()
        now_s = fmt_dt(now_dt)

        # Seed default Admin account if missing
        if cur.execute("SELECT COUNT(*) FROM users WHERE email=?", ("admin@roboflow.ai",)).fetchone()[0] == 0:
            ph, salt = hash_password("Admin@2026")
            cur.execute("""
                INSERT INTO users (
                    id, email, full_name, company_name, role, password_hash, salt,
                    plan_id, billing_cycle, shuttle_limit, site_limit, status, created_at
                ) VALUES (?, ?, ?, ?, 'admin', ?, ?, 'enterprise', 'annual', 9999, 999, 'active', ?)
            """, ("usr-admin-01", "admin@roboflow.ai", "Platform Administrator", "ROBOFLOW-AI Ops", ph, salt, now_s))

        # Seed default Demo Client User account (Growth Annual sample from Revenue PDF) if missing
        if cur.execute("SELECT COUNT(*) FROM users WHERE email=?", ("demo@clientwarehouse.io",)).fetchone()[0] == 0:
            ph, salt = hash_password("User@2026")
            plan_end_s = fmt_dt(now_dt + timedelta(days=365))
            cur.execute("""
                INSERT INTO users (
                    id, email, full_name, company_name, role, password_hash, salt,
                    plan_id, billing_cycle, plan_started_at, plan_expires_at,
                    shuttle_limit, site_limit, status, created_at
                ) VALUES (?, ?, ?, ?, 'user', ?, ?, 'growth', 'annual', ?, ?, 60, 3, 'active', ?)
            """, ("usr-demo-01", "demo@clientwarehouse.io", "Alex Rivera (Demo)", "Demo Client Fulfillment", ph, salt, now_s, plan_end_s, now_s))
            cur.execute("""
                INSERT INTO billing_events (id, user_id, action, plan_id, billing_cycle, amount_usd, note, created_at)
                VALUES (?, ?, 'subscribed_annual', 'growth', 'annual', 720000, 'Growth Annual licence (proposed estimate — Demo Mode)', ?)
            """, ("bil-seed-01", "usr-demo-01", now_s))

        # Seed clearly labeled DEMO partner e-commerce company entries if empty
        if cur.execute("SELECT COUNT(*) FROM partners").fetchone()[0] == 0:
            demo_partners = [
                ("prt-demo-01", "ApexMart Logistics (Demo)", "Priya Nair", "ops@apexmart-demo.example", "AP-South-1", 2, 22, "growth", "annual", 60000, "active", "Growth annual (₹7,20,000/yr) — sample estimate", 1, now_s),
                ("prt-demo-02", "SwiftCart Fulfillment (Demo)", "Marcus Chen", "fleet@swiftcart-demo.example", "AP-West-1", 1, 10, "starter", "monthly", 36000, "active", "Starter monthly (₹36,000/mo) — sample estimate", 1, now_s),
                ("prt-demo-03", "NovaRetail Hubs (Demo)", "Elena Gomez", "robotics@novaretail-demo.example", "EU-Central-1", 1, 8, "starter", "quarterly", 34200, "active", "Starter quarterly (₹1,02,600/qtr) — sample estimate", 1, now_s),
                ("prt-demo-04", "UrbanBox Express (Demo)", "Devon Patel", "platform@urbanbox-demo.example", "AP-South-2", 3, 46, "enterprise", "annual", 100000, "active", "Enterprise annual (₹12,00,000/yr) — sample estimate", 1, now_s),
            ]
            cur.executemany("""
                INSERT INTO partners (
                    id, company_name, contact_name, contact_email, region, warehouse_count,
                    active_shuttles, plan_id, billing_cycle, monthly_value_usd, status, notes, is_demo, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, demo_partners)

        conn.commit()
        conn.close()


# ---------------------------------------------------------------------------
# Smart Help Chatbot Engine (Knowledge-Grounded + Live SQLite Context)
# ---------------------------------------------------------------------------
def build_help_reply(question, conn):
    q = (question or "").strip().lower()
    if not q:
        return {
            "reply": "Hi! I'm the **ROBOFLOW-AI Help Assistant**. Ask me anything about robot deadlocks, uploading warehouse PDF blueprints, battery charging, Plans, 8-Week Pilot & ₹ pricing, Cloud API webhooks, or Admin/User logins.",
            "actions": [
                {"label": "Open Simulator", "action": "feat:simulator"},
                {"label": "View ₹ Plans", "action": "portal:user_trial"},
            ],
            "source": "knowledge_base",
        }

    # Fetch live context from SQLite so answers stay accurate
    sites_c = conn.execute("SELECT COUNT(*) FROM sites").fetchone()[0]
    bps_c = conn.execute("SELECT COUNT(*) FROM blueprints").fetchone()[0]
    ords_c = conn.execute("SELECT COALESCE(SUM(order_count), 0) FROM wms_orders").fetchone()[0]
    bm = conn.execute("SELECT * FROM benchmarks ORDER BY created_at DESC LIMIT 1").fetchone()
    bm_d = dict(bm) if bm else None

    # 1. Pricing / Plans / Pilot / Rupees / Monthly / Quarterly / Annual
    if any(k in q for k in ("price", "pricing", "plan", "cost", "rupee", "inr", "₹", "monthly", "quarterly", "annual", "year", "trial", "free", "pilot", "mapping", "integration", "billing", "pay", "subscribe", "upgrade", "licence", "license")):
        return {
            "reply": (
                "**ROBOFLOW-AI Subscription Plans & One-Time Fees (INR — proposed estimates):**\n"
                "• **Starter (up to 30 robots):** **₹36,000/mo** · Quarterly **₹1,02,600** (5% off) · Annual **₹3,60,000/yr** (2 months free • **₹1,000/robot/mo**)\n"
                "• **Growth (up to 60 robots):** **₹72,000/mo** · Quarterly **₹2,05,200** (5% off) · Annual **₹7,20,000/yr** (2 months free • **₹1,000/robot/mo**)\n"
                "• **Enterprise (up to 80 robots):** **₹1,20,000/mo** · Quarterly **₹3,42,000** (5% off) · Annual **₹12,00,000/yr** (2 months free • **₹1,250/robot/mo**)\n"
                "• **One-time fees:** **8-week pilot ₹1,50,000** · **Warehouse mapping ₹75,000** · **Integration ₹2,50,000**\n"
                "• **Above 80 robots:** Custom quote. Enquiry & live demo are free.\n\n"
                "*All prices are proposed estimates in Demo Billing Mode; no money has been received.*"
            ),
            "actions": [
                {"label": "View Plans & Pilot", "action": "portal:user"},
                {"label": "Open Simulator", "action": "feat:simulator"},
            ],
            "source": "knowledge_base+live_plans",
        }

    # 2. Login / Admin / User / Password / Credentials / Partners
    if any(k in q for k in ("login", "sign in", "password", "admin", "account", "credential", "demo user", "partner", "company", "e-commerce", "ecommerce", "tie up")):
        return {
            "reply": (
                "**User & Admin Login Portals:**\n"
                "• **User Dashboard (Demo & Plans):** `demo@clientwarehouse.io` / `User@2026`\n"
                "• **Admin Dashboard (Prototype + Partners + Revenue):** `admin@roboflow.ai` / `Admin@2026`\n"
                "You can also click **Create account** inside User Login to register a new email and explore the live demo and choose a Starter, Growth, Enterprise licence, or 8-week pilot.\n\n"
                "*Honesty note:* Pre-seeded partner companies in the Admin Dashboard are clearly marked **DEMO** sample placeholders until you add real onboarded clients."
            ),
            "actions": [
                {"label": "Open User Login", "action": "portal:user"},
                {"label": "Open Admin Login", "action": "portal:admin"},
            ],
            "source": "knowledge_base",
        }

    # 3. Deadlock / Mode C / Mode A / A* / Algorithm / How it works / Pausing
    if any(k in q for k in ("deadlock", "stuck", "freeze", "pause", "mode c", "mode a", "a*", "astar", "algorithm", "coordinate", "solver", "collision", "yield", "how it works")):
        return {
            "reply": (
                "**Why ROBOFLOW-AI (Mode C) prevents deadlocks:**\n"
                "• **Baseline A* (Mode A)** plans each shuttle blindly — robots meet head-on in narrow aisles and freeze permanently.\n"
                "• **ROBOFLOW-AI (Mode C)** combines:\n"
                "  1. **Congestion-aware A*** (routes around busy traffic cells using heat penalties)\n"
                "  2. **Space-time `(x, y, t)` reservations** (prevents two robots entering the same cell or swapping positions)\n"
                "  3. **Priority yield & instant side-step recovery** (idle shuttles never linger on pick stations)\n"
                "  4. **Battery-only pausing** (active shuttles only stop inside a `CHG` dock to recharge)."
            ),
            "actions": [
                {"label": "Open Live Simulator", "action": "feat:simulator"},
                {"label": "View Approach Comparison", "action": "feat:compare"},
            ],
            "source": "knowledge_base",
        }

    # 4. Blueprint / PDF / Image / Upload / Map / Floor plan
    if any(k in q for k in ("blueprint", "pdf", "upload", "image", "png", "jpg", "csv", "txt", "json", "floor", "layout", "map", "analyze", "narrow")):
        return {
            "reply": (
                "**How to upload & analyze a warehouse blueprint:**\n"
                "1. Click **Open Blueprint Builder** (below or from Feature **03**).\n"
                "2. Upload a **PDF, TXT, CSV, JSON spec**, or a **PNG/JPG floor plan** (use *Auto-Map Walls* for images).\n"
                "3. Click **🧠 Analyze** to detect narrow corridors, open floor %, optimal shuttle count, and recommended charger docks.\n"
                "4. Click **+ Add Chargers** if needed, optionally click **☁ Save Blueprint to Cloud DB** (`" + str(bps_c) + "` saved right now), then press **▶ Apply Recommended Solution & Run**!"
            ),
            "actions": [
                {"label": "Open Blueprint Builder", "action": "bp"},
                {"label": "View Feature 03", "action": "feat:blueprint"},
            ],
            "source": "knowledge_base+sqlite",
        }

    # 5. Battery / Charging / Charger / Dock
    if any(k in q for k in ("battery", "charge", "charger", "dock", "soc", "power", "queue")):
        return {
            "reply": (
                "**Battery & Charger Dock Management:**\n"
                "• Each shuttle tracks its State of Charge (SoC) and routes to perimeter **`CHG`** docks automatically before running dry.\n"
                "• **Dual-threshold policy:** normal return exits at ~94% charge, flash-sale burst mode exits early at ~80% to protect throughput, and idle bots below 60% proactively top up.\n"
                "• Queue-aware dock assignment spreads bots across open chargers to avoid charger-lane pileups."
            ),
            "actions": [
                {"label": "Watch Chargers Live", "action": "feat:simulator"},
            ],
            "source": "knowledge_base",
        }

    # 6. Benchmark / Results / Metrics / Cycle time / CSV / Performance
    if any(k in q for k in ("benchmark", "result", "metric", "throughput", "completed", "cycle", "idle", "score", "csv", "export", "stats", "performance")):
        if bm_d:
            extra = (
                f"\n\n**Latest saved SQLite run (`{bm_d['id']}` — {bm_d['map_name']}, {bm_d['bots']} bots, {bm_d['ticks']} ticks):**\n"
                f"• Deadlocks: **{bm_d['deadlocks_a']} → {bm_d['deadlocks_c']}**\n"
                f"• Completed Orders: **{bm_d['completed_a']} → {bm_d['completed_c']}**\n"
                f"• Pick Station Idle %: **{bm_d['idle_pct_a']} → {bm_d['idle_pct_c']}**\n"
                f"• Charger Queue Wait: **{bm_d['charger_wait_a']} → {bm_d['charger_wait_c']}**"
            )
        else:
            extra = "\n\nNo benchmark is saved in SQLite yet — click **Run Benchmark** to measure a live 300-tick run!"
        return {
            "reply": (
                "**300-Tick Seeded Benchmark:** Both Mode A and Mode C run on the exact same map, fleet size, random seed, and a flash-sale burst at tick 80." + extra +
                "\n\n*Tip:* Higher average cycle time on Mode C can happen when Mode A deadlocks early (averaging only a few fast early orders while Mode C keeps fulfilling the whole queue)."
            ),
            "actions": [
                {"label": "Run Benchmark", "action": "bench"},
                {"label": "Open Cloud History", "action": "feat:cloud"},
            ],
            "source": "sqlite_live",
        }

    # 7. Flash-sale / Burst / Orders / Webhook / WMS / ERP
    if any(k in q for k in ("flash", "burst", "order", "webhook", "wms", "erp", "curl", "ingest", "push", "spike")):
        return {
            "reply": (
                "**Flash-Sale Order Bursts & WMS Webhooks:**\n"
                "• Inside the simulator, click **⚡ Flash-Sale Burst** to inject +14 urgent orders live.\n"
                "• From any external ERP/WMS system, send `POST /api/orders/ingest` with `{site_id, source, priority: 'burst', count}`.\n"
                "• Server-Sent Events (`/api/stream`) pushes that wave live into **every connected browser tab**!\n"
                f"• Total WMS orders stored in SQLite right now: **{ords_c}**."
            ),
            "actions": [
                {"label": "Open Cloud API Panel", "action": "feat:cloud"},
                {"label": "Open Live Simulator", "action": "feat:simulator"},
            ],
            "source": "sqlite_live",
        }

    # 8. Cloud API / Database / Tech Stack / SSE / VDA 5050 / Hosting / Internet
    if any(k in q for k in ("api", "database", "sqlite", "db", "sse", "stream", "vda", "5050", "host", "internet", "server", "deploy", "tech", "stack", "cloud", "offline", "site")):
        return {
            "reply": (
                "**Tech Stack & Cloud Architecture:**\n"
                "• **Frontend:** Single-file HTML5 + CSS3 + Vanilla JS + Canvas 2D (works **online** with live sync and **offline** via `file://`).\n"
                "• **Backend:** Pure Python stdlib `ThreadingHTTPServer` (`roboflow_server.py`) with CORS, optional `ROBOFLOW_API_KEY`, and PBKDF2-SHA256 session auth.\n"
                f"• **Database:** Persistent **SQLite3** (`roboflow_cloud.db`) storing **{sites_c}** sites, **{bps_c}** blueprints, **{ords_c}** WMS orders, users, partners & billing history.\n"
                "• **Real-Time Sync:** Server-Sent Events (`/api/stream`) + illustrative **VDA 5050** fleet command JSON (`/api/schema/vda5050`).\n"
                "• **Public Hosting:** Currently live locally (`http://localhost:8080/`). For public internet HTTPS, deploy behind Nginx/Cloudflare or Render/Railway."
            ),
            "actions": [
                {"label": "Open Cloud API", "action": "feat:cloud"},
            ],
            "source": "sqlite_live",
        }

    # 9. Greeting / Thanks / Help overview
    if any(k in q for k in ("hi", "hello", "hey", "help", "support", "doubt", "guide", "start", "thank")):
        return {
            "reply": (
                "Hello! I'm happy to help you use **ROBOFLOW-AI**. Here are the quickest things I can explain:\n"
                "• **How Mode C prevents deadlocks & battery queues**\n"
                "• **How to upload & analyze a PDF / image warehouse blueprint**\n"
                "• **Enquiry & Demo Account, 8-Week Pilot & ₹ plans**\n"
                "• **User & Admin Login credentials and dashboards**\n"
                "• **Live Benchmark results, Cloud API webhooks & VDA 5050**\n\n"
                "Just type your question below or click a quick topic chip!"
            ),
            "actions": [
                {"label": "Try Live Simulator", "action": "feat:simulator"},
                {"label": "View ₹ Plans", "action": "portal:user"},
            ],
            "source": "knowledge_base",
        }

    # Fallback helpful answer
    return {
        "reply": (
            "I don't have a specific match for that exact phrase yet, but here's where I can help right away:\n"
            "• Ask about **deadlocks / Mode C**, **battery charging**, **blueprint PDF upload**, **300-tick benchmark results**, **Plans & 8-Week Pilot**, **User/Admin logins**, or **Cloud API / WMS webhooks**.\n"
            "*Note:* I'm a knowledge-based help assistant grounded in the ROBOFLOW-AI platform (not connected to an external live human agent)."
        ),
        "actions": [
            {"label": "Open Live Simulator", "action": "feat:simulator"},
            {"label": "Open Blueprint Builder", "action": "bp"},
            {"label": "View ₹ Plans", "action": "portal:user"},
        ],
        "source": "fallback",
    }

# ---------------------------------------------------------------------------
# HTTP Request Handler
# ---------------------------------------------------------------------------
class RoboFlowHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        # Clean concise log line
        print(f"[{datetime.now().strftime('%H:%M:%S')}] {self.address_string()} {fmt % args}")

    def send_cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key, X-Session-Token")

    def send_json(self, code, obj):
        body = json.dumps(obj, indent=2).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_cors()
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    def read_json(self):
        raw_len = self.headers.get("Content-Length", "0")
        try:
            length = int(raw_len)
        except ValueError:
            raise ValueError("Invalid Content-Length header")
        if length <= 0:
            return None
        if length > 2_000_000:
            raise ValueError("Request body too large (max 2 MB)")
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def get_session_token(self):
        tok = self.headers.get("X-Session-Token", "").strip()
        if not tok:
            auth = self.headers.get("Authorization", "").strip()
            if auth.lower().startswith("bearer "):
                tok = auth[7:].strip()
        return tok

    def get_session_user(self):
        tok = self.get_session_token()
        if not tok:
            return None
        with _db_lock:
            conn = get_conn()
            srow = conn.execute("SELECT * FROM sessions WHERE token=?", (tok,)).fetchone()
            if not srow:
                conn.close()
                return None
            exp = parse_dt(srow["expires_at"])
            if exp and exp < utc_now_dt():
                conn.execute("DELETE FROM sessions WHERE token=?", (tok,))
                conn.commit()
                conn.close()
                return None
            urow = conn.execute("SELECT * FROM users WHERE id=?", (srow["user_id"],)).fetchone()
            conn.close()
        if not urow or urow["status"] != "active":
            return None
        return dict(urow)

    def require_user(self, admin_only=False):
        u = self.get_session_user()
        if not u:
            self.send_json(401, {"error": "Authentication required. Please log in."})
            return None
        if admin_only and u.get("role") != "admin":
            self.send_json(403, {"error": "Admin privileges required."})
            return None
        return u

    def is_authorized(self, is_write=False):
        if not API_KEY or not is_write:
            return True
        tok = self.headers.get("X-API-Key", "")
        if not tok:
            auth = self.headers.get("Authorization", "")
            if auth.lower().startswith("bearer "):
                tok = auth[7:].strip()
        return hmac.compare_digest(tok, API_KEY)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_cors()
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)

        # Serve main web app
        if path in ("/", "/index.html", "/ROBOFLOW-AI.html"):
            if not os.path.exists(HTML_FILE):
                self.send_json(404, {"error": "ROBOFLOW-AI.html not found"})
                return
            with open(HTML_FILE, "rb") as f:
                body = f.read()
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            return

        # Live Server-Sent Events stream
        if path == "/api/stream":
            if IS_SERVERLESS:
                hello = json.dumps({"status": "connected", "serverless": True, "time": utc_now(), "clients": 1})
                body = f"retry: 60000\nevent: connected\ndata: {hello}\n\n".encode("utf-8")
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Content-Length", str(len(body)))
                    self.send_cors()
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_cors()
            self.end_headers()
            q = queue.Queue(maxsize=50)
            with _sse_lock:
                _sse_clients.append(q)
            try:
                hello = json.dumps({"status": "connected", "time": utc_now(), "clients": len(_sse_clients)})
                self.wfile.write(f"event: connected\ndata: {hello}\n\n".encode("utf-8"))
                self.wfile.flush()
                while True:
                    try:
                        msg = q.get(timeout=15)
                        self.wfile.write(msg)
                        self.wfile.flush()
                    except queue.Empty:
                        # Heartbeat keeps connection alive through proxies
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                with _sse_lock:
                    if q in _sse_clients:
                        _sse_clients.remove(q)
            return

        # REST: Health & Live Status
        if path == "/api/health":
            with _db_lock:
                conn = get_conn()
                sites = conn.execute("SELECT COUNT(*) FROM sites").fetchone()[0]
                bps = conn.execute("SELECT COUNT(*) FROM blueprints").fetchone()[0]
                bms = conn.execute("SELECT COUNT(*) FROM benchmarks").fetchone()[0]
                ords = conn.execute("SELECT COALESCE(SUM(order_count), 0) FROM wms_orders").fetchone()[0]
                conn.close()
            with _sse_lock:
                clients = len(_sse_clients)
            self.send_json(200, {
                "service": "ROBOFLOW-AI Cloud Coordinator",
                "status": "online",
                "serverless": IS_SERVERLESS,
                "database": "sqlite3 (/tmp ephemeral demo)" if IS_SERVERLESS else "sqlite3 (persistent)",
                "db_file": os.path.basename(DB_FILE),
                "auth_enabled": bool(API_KEY),
                "uptime_sec": round(time.time() - START_TIME, 1),
                "live_sse_clients": clients,
                "counts": {"sites": sites, "blueprints": bps, "benchmarks": bms, "wms_orders_ingested": ords},
                "timestamp": utc_now(),
            })
            return

        # REST: Sites
        if path == "/api/sites":
            with _db_lock:
                conn = get_conn()
                rows = [dict(r) for r in conn.execute("SELECT * FROM sites ORDER BY created_at ASC").fetchall()]
                conn.close()
            self.send_json(200, {"sites": rows})
            return

        # REST: Blueprints
        if path == "/api/blueprints":
            with _db_lock:
                conn = get_conn()
                rows = conn.execute("SELECT * FROM blueprints ORDER BY created_at DESC LIMIT 50").fetchall()
                conn.close()
            out = []
            for r in rows:
                d = dict(r)
                d["grid"] = json.loads(d.pop("grid_json"))
                out.append(d)
            self.send_json(200, {"blueprints": out})
            return

        # REST: Recent WMS Ingested Orders
        if path == "/api/orders":
            site_id = qs.get("site_id", [None])[0]
            with _db_lock:
                conn = get_conn()
                if site_id:
                    rows = conn.execute("SELECT * FROM wms_orders WHERE site_id=? ORDER BY created_at DESC LIMIT 40", (site_id,)).fetchall()
                else:
                    rows = conn.execute("SELECT * FROM wms_orders ORDER BY created_at DESC LIMIT 40").fetchall()
                conn.close()
            self.send_json(200, {"orders": [dict(r) for r in rows]})
            return

        # REST: Benchmarks History
        if path == "/api/benchmarks":
            with _db_lock:
                conn = get_conn()
                rows = [dict(r) for r in conn.execute("SELECT * FROM benchmarks ORDER BY created_at DESC LIMIT 50").fetchall()]
                conn.close()
            self.send_json(200, {"benchmarks": rows})
            return

        # REST: Server-Side CSV Export of All Stored Benchmarks
        if path == "/api/benchmarks/export.csv":
            with _db_lock:
                conn = get_conn()
                rows = conn.execute("SELECT * FROM benchmarks ORDER BY created_at DESC").fetchall()
                conn.close()
            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow([
                "id", "created_at", "site_id", "map_name", "bots", "seed", "ticks",
                "deadlocks_a", "deadlocks_c", "completed_a", "completed_c",
                "idle_pct_a", "idle_pct_c", "cycle_a", "cycle_c",
                "charger_wait_a", "charger_wait_c", "recoveries_c"
            ])
            for r in rows:
                writer.writerow([r[k] for k in r.keys()])
            body = buf.getvalue().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", 'attachment; filename="ROBOFLOW_AI_Cloud_Benchmarks.csv"')
            self.send_header("Content-Length", str(len(body)))
            self.send_cors()
            self.end_headers()
            self.wfile.write(body)
            return

        # REST: VDA 5050-inspired sample command schema
        if path == "/api/schema/vda5050":
            self.send_json(200, {
                "note": "Illustrative VDA 5050-inspired fleet command envelope for future physical AMR bridge",
                "headerId": 1042,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "version": "2.0.0",
                "manufacturer": "ROBOFLOW-AI",
                "serialNumber": "SHUTTLE-R1",
                "orderId": "ORD-2026-0042",
                "orderUpdateId": 1,
                "nodes": [
                    {"nodeId": "cell_4_6", "sequenceId": 0, "released": True, "nodePosition": {"x": 4, "y": 6, "mapId": "site-hyd-01"}},
                    {"nodeId": "cell_5_6", "sequenceId": 2, "released": True, "nodePosition": {"x": 5, "y": 6, "mapId": "site-hyd-01"}},
                ],
                "edges": [
                    {"edgeId": "e_4_6__5_6", "sequenceId": 1, "startNodeId": "cell_4_6", "endNodeId": "cell_5_6", "released": True}
                ],
            })
            return

        # REST: Plans Catalog (Public)
        if path == "/api/plans":
            self.send_json(200, {
                "currency": "INR",
                "currency_symbol": "₹",
                "plans": PLAN_CATALOG,
                "one_time_fees": ONE_TIME_FEES,
                "pilot_plan": PILOT_PLAN_WEEKS,
                "example_revenue": EXAMPLE_REVENUE,
                "note": "All prices are proposed estimates; no money has been received.",
                "billing_mode": "demo_simulated",
            })
            return

        # REST: Current Authenticated User Session
        if path == "/api/auth/me":
            u = self.require_user(admin_only=False)
            if not u:
                return
            self.send_json(200, {"user": serialize_user(u)})
            return

        # REST: User Billing History
        if path == "/api/billing/history":
            u = self.require_user(admin_only=False)
            if not u:
                return
            with _db_lock:
                conn = get_conn()
                rows = [dict(r) for r in conn.execute(
                    "SELECT * FROM billing_events WHERE user_id=? ORDER BY created_at DESC LIMIT 40", (u["id"],)
                ).fetchall()]
                conn.close()
            self.send_json(200, {"history": rows})
            return

        # REST: Admin Overview (Prototype Details + Partner Metrics + Users Summary)
        if path == "/api/admin/overview":
            u = self.require_user(admin_only=True)
            if not u:
                return
            with _db_lock:
                conn = get_conn()
                sites_c = conn.execute("SELECT COUNT(*) FROM sites").fetchone()[0]
                bps_c = conn.execute("SELECT COUNT(*) FROM blueprints").fetchone()[0]
                bms_c = conn.execute("SELECT COUNT(*) FROM benchmarks").fetchone()[0]
                ords_c = conn.execute("SELECT COALESCE(SUM(order_count), 0) FROM wms_orders").fetchone()[0]
                latest_bm = conn.execute("SELECT * FROM benchmarks ORDER BY created_at DESC LIMIT 1").fetchone()
                partners = [dict(r) for r in conn.execute("SELECT * FROM partners").fetchall()]
                users = [dict(r) for r in conn.execute("SELECT * FROM users WHERE role='user'").fetchall()]
                conn.close()
            with _sse_lock:
                sse_c = len(_sse_clients)

            demo_mrr = sum(p["monthly_value_usd"] for p in partners if p["status"] == "active" and p["is_demo"])
            live_partner_mrr = sum(p["monthly_value_usd"] for p in partners if p["status"] == "active" and not p["is_demo"])
            total_partner_shuttles = sum(p["active_shuttles"] for p in partners if p["status"] in ("active", "trial"))
            total_partner_wh = sum(p["warehouse_count"] for p in partners)

            user_mrr = 0
            plan_counts = {"none": 0, "starter": 0, "growth": 0, "enterprise": 0}
            cycle_counts = {"demo": 0, "monthly": 0, "quarterly": 0, "annual": 0}
            for usr in users:
                pid = usr.get("plan_id") or "none"
                cyc = usr.get("billing_cycle") or "demo"
                if pid not in plan_counts:
                    pid = "none"
                plan_counts[pid] = plan_counts.get(pid, 0) + 1
                cycle_counts[cyc] = cycle_counts.get(cyc, 0) + 1
                plan_obj = PLAN_MAP.get(pid)
                if plan_obj and usr.get("status") == "active":
                    user_mrr += plan_monthly_eq(plan_obj, cyc)

            partner_plan_counts = {"starter": 0, "growth": 0, "enterprise": 0}
            for p in partners:
                pid = p.get("plan_id") or "starter"
                partner_plan_counts[pid] = partner_plan_counts.get(pid, 0) + 1

            self.send_json(200, {
                "prototype": {
                    "name": "ROBOFLOW-AI",
                    "engine": "Mode C — Decentralized Multi-Agent Coordination + Congestion-Aware A*",
                    "modules": [
                        "Space-Time (x, y, t) Reservation Table",
                        "Local Conflict Detection & Priority Yield Recovery",
                        "Dual-Threshold Battery & Queue-Aware Charger Routing",
                        "Flash-Sale Order Burst Injector & Dynamic Task Allocation",
                        "PDF / TXT / CSV / JSON / Image Blueprint Analyzer",
                        "300-Tick Deterministic A vs. C Benchmark Engine",
                        "REST API + Live Server-Sent Events (SSE) Cloud Sync",
                    ],
                    "storage": "SQLite3 (roboflow_cloud.db)",
                    "auth": "PBKDF2-SHA256 + SQLite Session Tokens (RBAC)",
                    "uptime_sec": round(time.time() - START_TIME, 1),
                    "live_sse_clients": sse_c,
                    "api_endpoints": [
                        "GET /api/health", "GET /api/plans", "POST /api/auth/register", "POST /api/auth/login",
                        "GET /api/sites", "GET/POST/DELETE /api/blueprints", "POST /api/orders/ingest",
                        "GET/POST /api/benchmarks", "GET /api/benchmarks/export.csv", "GET /api/stream",
                        "GET /api/schema/vda5050", "POST /api/billing/subscribe",
                        "GET/POST/PUT/DELETE /api/admin/partners", "GET/PUT /api/admin/users",
                    ],
                    "counts": {"sites": sites_c, "blueprints": bps_c, "benchmarks": bms_c, "wms_orders_ingested": ords_c},
                    "latest_benchmark": dict(latest_bm) if latest_bm else None,
                },
                "metrics": {
                    "total_partners": len(partners),
                    "active_partners": sum(1 for p in partners if p["status"] == "active"),
                    "trial_partners": sum(1 for p in partners if p["status"] == "trial"),
                    "demo_partner_count": sum(1 for p in partners if p["is_demo"]),
                    "total_partner_warehouses": total_partner_wh,
                    "total_partner_shuttles": total_partner_shuttles,
                    "total_users": len(users),
                    "active_user_trials": sum(1 for usr in users if usr.get("billing_cycle") == "demo"),
                    "example_revenue": EXAMPLE_REVENUE,
                    "one_time_fees": ONE_TIME_FEES,
                    "demo_partner_mrr_usd": demo_mrr,
                    "live_partner_mrr_usd": live_partner_mrr,
                    "registered_user_mrr_usd": user_mrr,
                    "currency": "INR",
                    "currency_symbol": "₹",
                    "plan_counts_users": plan_counts,
                    "plan_counts_partners": partner_plan_counts,
                    "cycle_counts_users": cycle_counts,
                },
            })
            return

        # REST: Admin Partner Companies List
        if path == "/api/admin/partners":
            u = self.require_user(admin_only=True)
            if not u:
                return
            with _db_lock:
                conn = get_conn()
                rows = [dict(r) for r in conn.execute("SELECT * FROM partners ORDER BY is_demo ASC, created_at DESC").fetchall()]
                conn.close()
            self.send_json(200, {"partners": rows})
            return

        # REST: Admin Registered Users List
        if path == "/api/admin/users":
            u = self.require_user(admin_only=True)
            if not u:
                return
            with _db_lock:
                conn = get_conn()
                rows = [serialize_user(r) for r in conn.execute("SELECT * FROM users ORDER BY role ASC, created_at DESC").fetchall()]
                conn.close()
            self.send_json(200, {"users": rows})
            return

        self.send_json(404, {"error": f"Unknown endpoint: {path}"})

    def do_POST(self):
        if not self.is_authorized(is_write=True):
            self.send_json(401, {"error": "Unauthorized: invalid or missing API key"})
            return
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            body = self.read_json() or {}
        except Exception as e:
            self.send_json(400, {"error": f"Invalid JSON: {e}"})
            return

        # Create new warehouse site
        if path == "/api/sites":
            name = str(body.get("name", "")).strip()[:48]
            region = str(body.get("region", "custom-region")).strip()[:32]
            preset = str(body.get("map_preset", "classic")).strip()[:24]
            try:
                bots = parse_int(body.get("shuttle_count"), 12, lo=6, hi=18, field="shuttle_count")
            except ValueError as e:
                self.send_json(400, {"error": str(e)})
                return
            if not name:
                self.send_json(400, {"error": "Site name required"})
                return
            sid = "site-" + uuid.uuid4().hex[:8]
            rec = {"id": sid, "name": name, "region": region, "map_preset": preset, "shuttle_count": bots, "created_at": utc_now()}
            with _db_lock:
                conn = get_conn()
                try:
                    conn.execute(
                        "INSERT INTO sites (id, name, region, map_preset, shuttle_count, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                        (sid, name, region, preset, bots, rec["created_at"])
                    )
                    conn.commit()
                finally:
                    conn.close()
            broadcast_event("site_created", rec)
            self.send_json(201, rec)
            return

        # Save custom blueprint to SQLite & broadcast to connected clients
        if path == "/api/blueprints":
            name = str(body.get("name", "Shared Blueprint")).strip()[:40]
            try:
                w = parse_int(body.get("w"), 18, lo=12, hi=24, field="w")
                h = parse_int(body.get("h"), 11, lo=8, hi=15, field="h")
            except ValueError as e:
                self.send_json(400, {"error": str(e)})
                return
            grid = body.get("grid")
            if not isinstance(grid, list) or len(grid) < 8 or not all(isinstance(r, list) for r in grid):
                self.send_json(400, {"error": "Valid 2D grid array required"})
                return
            def cell_is_wall(ry, cx):
                if ry < 0 or ry >= len(grid):
                    return True
                row = grid[ry]
                if cx < 0 or cx >= len(row):
                    return True
                return row[cx] == 1
            narrow = 0
            chargers = 0
            for y in range(min(h, len(grid))):
                row = grid[y]
                for x in range(min(w, len(row))):
                    v = row[x]
                    if v == 3:
                        chargers += 1
                    elif v == 0:
                        vw = cell_is_wall(y - 1, x) and cell_is_wall(y + 1, x)
                        hw = cell_is_wall(y, x - 1) and cell_is_wall(y, x + 1)
                        if vw or hw:
                            narrow += 1
            bid = "bp-" + uuid.uuid4().hex[:8]
            site_id = str(body.get("site_id", "site-hyd-01"))
            now = utc_now()
            with _db_lock:
                conn = get_conn()
                try:
                    conn.execute(
                        "INSERT INTO blueprints (id, name, site_id, width, height, grid_json, narrow_cells, chargers, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (bid, name, site_id, w, h, json.dumps(grid), narrow, chargers, now)
                    )
                    conn.commit()
                finally:
                    conn.close()
            rec = {"id": bid, "name": name, "site_id": site_id, "w": w, "h": h, "narrow_cells": narrow, "chargers": chargers, "created_at": now, "grid": grid}
            broadcast_event("blueprint_saved", {k: v for k, v in rec.items() if k != "grid"})
            self.send_json(201, rec)
            return

        # Real External E-Commerce / WMS Webhook Order Ingestion!
        if path == "/api/orders/ingest":
            site_id = str(body.get("site_id", "site-hyd-01"))[:32]
            source = str(body.get("source", "external-wms")).strip()[:36]
            priority = "burst" if str(body.get("priority", "normal")).lower() in ("burst", "high", "urgent", "express") else "normal"
            try:
                count = parse_int(body.get("count"), 10, lo=1, hi=60, field="count")
            except ValueError as e:
                self.send_json(400, {"error": str(e)})
                return
            oid = "ord-" + uuid.uuid4().hex[:8]
            now = utc_now()
            with _db_lock:
                conn = get_conn()
                try:
                    conn.execute(
                        "INSERT INTO wms_orders (id, site_id, source, priority, order_count, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                        (oid, site_id, source, priority, count, now)
                    )
                    conn.commit()
                finally:
                    conn.close()
            evt = {"id": oid, "site_id": site_id, "source": source, "priority": priority, "count": count, "created_at": now}
            broadcast_event("order_burst", evt)
            self.send_json(201, {"accepted": True, **evt})
            return

        # Persist real Benchmark run to SQLite
        if path == "/api/benchmarks":
            rid = "bm-" + uuid.uuid4().hex[:8]
            now = utc_now()
            try:
                rec = (
                    rid,
                    str(body.get("site_id", "site-hyd-01")),
                    str(body.get("map_name", "Unknown"))[:48],
                    parse_int(body.get("bots"), 12, lo=1, field="bots"),
                    parse_int(body.get("seed"), 2026, field="seed"),
                    parse_int(body.get("ticks"), 300, lo=1, field="ticks"),
                    parse_int(body.get("deadlocks_a"), 0, lo=0, field="deadlocks_a"),
                    parse_int(body.get("deadlocks_c"), 0, lo=0, field="deadlocks_c"),
                    parse_int(body.get("completed_a"), 0, lo=0, field="completed_a"),
                    parse_int(body.get("completed_c"), 0, lo=0, field="completed_c"),
                    str(body.get("idle_pct_a", "—")),
                    str(body.get("idle_pct_c", "—")),
                    str(body.get("cycle_a", "—")),
                    str(body.get("cycle_c", "—")),
                    parse_int(body.get("charger_wait_a"), 0, lo=0, field="charger_wait_a"),
                    parse_int(body.get("charger_wait_c"), 0, lo=0, field="charger_wait_c"),
                    parse_int(body.get("recoveries_c"), 0, lo=0, field="recoveries_c"),
                    now,
                )
            except ValueError as e:
                self.send_json(400, {"error": str(e)})
                return
            with _db_lock:
                conn = get_conn()
                try:
                    conn.execute("""
                        INSERT INTO benchmarks (
                            id, site_id, map_name, bots, seed, ticks,
                            deadlocks_a, deadlocks_c, completed_a, completed_c,
                            idle_pct_a, idle_pct_c, cycle_a, cycle_c,
                            charger_wait_a, charger_wait_c, recoveries_c, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, rec)
                    conn.commit()
                finally:
                    conn.close()
            payload = {"id": rid, "created_at": now, "map_name": rec[2], "completed_a": rec[8], "completed_c": rec[9], "deadlocks_a": rec[6], "deadlocks_c": rec[7]}
            broadcast_event("benchmark_saved", payload)
            self.send_json(201, payload)
            return

        # Auth: Public User Registration (Creates Enquiry & Demo Account)
        if path == "/api/auth/register":
            email = str(body.get("email", "")).strip().lower()[:120]
            password = str(body.get("password", ""))
            full_name = str(body.get("full_name", "")).strip()[:80]
            company = str(body.get("company_name", "")).strip()[:80] or "My Warehouse"
            if "@" not in email or len(password) < 6 or not full_name:
                self.send_json(400, {"error": "Provide a valid email, full name, and password (6+ characters)."})
                return
            uid = "usr-" + uuid.uuid4().hex[:8]
            ph, salt = hash_password(password)
            now_dt = utc_now_dt()
            now_s = fmt_dt(now_dt)
            try:
                with _db_lock:
                    conn = get_conn()
                    conn.execute("""
                        INSERT INTO users (
                            id, email, full_name, company_name, role, password_hash, salt,
                            plan_id, billing_cycle, trial_started_at, trial_ends_at,
                            shuttle_limit, site_limit, status, created_at
                        ) VALUES (?, ?, ?, ?, 'user', ?, ?, 'none', 'demo', NULL, NULL, 10, 1, 'active', ?)
                    """, (uid, email, full_name, company, ph, salt, now_s))
                    conn.execute("""
                        INSERT INTO billing_events (id, user_id, action, plan_id, billing_cycle, amount_usd, note, created_at)
                        VALUES (?, ?, 'demo_registered', 'none', 'demo', 0, 'Free enquiry & demo account created — choose 8-week pilot or licence to continue', ?)
                    """, ("bil-" + uuid.uuid4().hex[:8], uid, now_s))
                    tok = secrets.token_urlsafe(32)
                    exp_s = fmt_dt(now_dt + timedelta(days=7))
                    conn.execute("INSERT INTO sessions (token, user_id, role, created_at, expires_at) VALUES (?, ?, 'user', ?, ?)", (tok, uid, now_s, exp_s))
                    urow = conn.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()
                    conn.commit()
                    conn.close()
            except sqlite3.IntegrityError:
                self.send_json(409, {"error": "An account with this email already exists. Please sign in."})
                return
            broadcast_event("user_updated", {"id": uid})
            self.send_json(201, {"token": tok, "user": serialize_user(urow)})
            return

        # Auth: Sign In (Admin or User)
        if path == "/api/auth/login":
            email = str(body.get("email", "")).strip().lower()
            password = str(body.get("password", ""))
            expected_role = str(body.get("expected_role", "")).strip().lower()
            with _db_lock:
                conn = get_conn()
                urow = conn.execute("SELECT * FROM users WHERE email=?", (email,)).fetchone()
                if not urow or not verify_password(password, urow["password_hash"], urow["salt"]):
                    conn.close()
                    self.send_json(401, {"error": "Invalid email or password."})
                    return
                if urow["status"] != "active":
                    conn.close()
                    self.send_json(403, {"error": "This account is suspended. Contact platform admin."})
                    return
                if expected_role and urow["role"] != expected_role:
                    conn.close()
                    self.send_json(403, {"error": f"Please use the {urow['role'].title()} Login tab for this account."})
                    return
                tok = secrets.token_urlsafe(32)
                now_dt = utc_now_dt()
                conn.execute(
                    "INSERT INTO sessions (token, user_id, role, created_at, expires_at) VALUES (?, ?, ?, ?, ?)",
                    (tok, urow["id"], urow["role"], fmt_dt(now_dt), fmt_dt(now_dt + timedelta(days=7)))
                )
                conn.commit()
                conn.close()
            self.send_json(200, {"token": tok, "user": serialize_user(urow)})
            return

        # Auth: Sign Out
        if path == "/api/auth/logout":
            tok = self.get_session_token()
            if tok:
                with _db_lock:
                    conn = get_conn()
                    conn.execute("DELETE FROM sessions WHERE token=?", (tok,))
                    conn.commit()
                    conn.close()
            self.send_json(200, {"ok": True})
            return

        # Billing: Subscribe Monthly / Quarterly (5% off) / Annual (2 months free) or book One-Time Fee
        if path == "/api/billing/subscribe":
            u = self.require_user(admin_only=False)
            if not u:
                return
            plan_id = str(body.get("plan_id", "")).strip().lower()
            cycle = str(body.get("billing_cycle", "annual")).strip().lower()
            now_dt = utc_now_dt()
            now_s = fmt_dt(now_dt)

            # One-time service fee booking (pilot_8wk, mapping, integration)
            if plan_id in ONETIME_MAP:
                svc = ONETIME_MAP[plan_id]
                with _db_lock:
                    conn = get_conn()
                    conn.execute("""
                        INSERT INTO billing_events (id, user_id, action, plan_id, billing_cycle, amount_usd, note, created_at)
                        VALUES (?, ?, 'onetime_requested', ?, 'one-time', ?, ?, ?)
                    """, ("bil-" + uuid.uuid4().hex[:8], u["id"], plan_id, svc["price_inr"], f"{svc['name']} (one-time proposed estimate — Demo Mode)", now_s))
                    urow = conn.execute("SELECT * FROM users WHERE id=?", (u["id"],)).fetchone()
                    conn.commit()
                    conn.close()
                broadcast_event("user_updated", {"id": u["id"], "onetime": plan_id})
                self.send_json(200, {"user": serialize_user(urow), "amount_inr": svc["price_inr"], "service": svc["name"], "billing_mode": "demo_simulated"})
                return

            if plan_id not in PLAN_MAP:
                self.send_json(400, {"error": "Unknown plan_id. Choose starter, growth, enterprise, pilot_8wk, mapping, or integration."})
                return
            plan = PLAN_MAP[plan_id]
            if cycle not in ("monthly", "quarterly", "annual"):
                cycle = "annual"
            amount = plan_cycle_total(plan, cycle)
            days = 365 if cycle == "annual" else (90 if cycle == "quarterly" else 30)
            plan_end_s = fmt_dt(now_dt + timedelta(days=days))
            action = f"subscribed_{cycle}"
            note = f"{plan['name']} ({cycle.title()}) — proposed estimate, Demo Billing Mode (no payment received)"
            with _db_lock:
                conn = get_conn()
                conn.execute("""
                    UPDATE users SET
                        plan_id=?, billing_cycle=?,
                        trial_started_at=NULL, trial_ends_at=NULL,
                        plan_started_at=?, plan_expires_at=?,
                        shuttle_limit=?, site_limit=?
                    WHERE id=?
                """, (plan_id, cycle, now_s, plan_end_s, plan["shuttle_limit"], plan["site_limit"], u["id"]))
                conn.execute("""
                    INSERT INTO billing_events (id, user_id, action, plan_id, billing_cycle, amount_usd, note, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, ("bil-" + uuid.uuid4().hex[:8], u["id"], action, plan_id, cycle, amount, note, now_s))
                urow = conn.execute("SELECT * FROM users WHERE id=?", (u["id"],)).fetchone()
                conn.commit()
                conn.close()
            broadcast_event("user_updated", {"id": u["id"], "plan_id": plan_id})
            self.send_json(200, {"user": serialize_user(urow), "amount_inr": amount, "billing_mode": "demo_simulated"})
            return

        # Admin: Add E-Commerce Partner Company
        if path == "/api/admin/partners":
            u = self.require_user(admin_only=True)
            if not u:
                return
            cname = str(body.get("company_name", "")).strip()[:80]
            if not cname:
                self.send_json(400, {"error": "Company name is required."})
                return
            pid_plan = str(body.get("plan_id", "starter")).strip().lower()
            if pid_plan not in PLAN_MAP:
                pid_plan = "starter"
            cycle = str(body.get("billing_cycle", "annual")).strip().lower()
            if cycle not in ("monthly", "quarterly", "annual"):
                cycle = "annual"
            pobj = PLAN_MAP[pid_plan]
            default_mrr = plan_monthly_eq(pobj, cycle)
            try:
                mrr = parse_int(body.get("monthly_value_usd"), default_mrr, lo=0, field="monthly_value_usd")
                whs = parse_int(body.get("warehouse_count"), 1, lo=1, field="warehouse_count")
                shuttles = parse_int(body.get("active_shuttles"), 12, lo=1, field="active_shuttles")
            except ValueError as e:
                self.send_json(400, {"error": str(e)})
                return
            status = str(body.get("status", "active")).strip().lower()
            if status not in ("active", "trial", "paused"):
                status = "active"
            rec_id = "prt-" + uuid.uuid4().hex[:8]
            now_s = fmt_dt(utc_now_dt())
            with _db_lock:
                conn = get_conn()
                try:
                    conn.execute("""
                        INSERT INTO partners (
                            id, company_name, contact_name, contact_email, region, warehouse_count,
                            active_shuttles, plan_id, billing_cycle, monthly_value_usd, status, notes, is_demo, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
                    """, (
                        rec_id, cname,
                        str(body.get("contact_name", "")).strip()[:60],
                        str(body.get("contact_email", "")).strip()[:100],
                        str(body.get("region", "AP-South-1")).strip()[:32],
                        whs,
                        shuttles,
                        pid_plan, cycle, mrr, status,
                        str(body.get("notes", "")).strip()[:200],
                        now_s,
                    ))
                    row = dict(conn.execute("SELECT * FROM partners WHERE id=?", (rec_id,)).fetchone())
                    conn.commit()
                finally:
                    conn.close()
            broadcast_event("partner_updated", {"id": rec_id})
            self.send_json(201, {"partner": row})
            return

        # Help Chatbot: Grounded Q&A with live SQLite metrics context
        if path == "/api/help/chat":
            msg = str(body.get("message", "")).strip()[:500]
            with _db_lock:
                conn = get_conn()
                try:
                    res = build_help_reply(msg, conn)
                finally:
                    conn.close()
            self.send_json(200, res)
            return

        self.send_json(404, {"error": f"Unknown endpoint: {path}"})

    def do_PUT(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            body = self.read_json() or {}
        except Exception as e:
            self.send_json(400, {"error": f"Invalid JSON: {e}"})
            return

        # Admin: Update Partner Company
        if path.startswith("/api/admin/partners/"):
            u = self.require_user(admin_only=True)
            if not u:
                return
            rec_id = path.split("/")[-1]
            with _db_lock:
                conn = get_conn()
                existing = conn.execute("SELECT * FROM partners WHERE id=?", (rec_id,)).fetchone()
                if not existing:
                    conn.close()
                    self.send_json(404, {"error": "Partner not found."})
                    return
                cur_d = dict(existing)
                status = str(body.get("status", cur_d["status"])).lower()
                if status not in ("active", "trial", "paused"):
                    status = cur_d["status"]
                plan_id = str(body.get("plan_id", cur_d["plan_id"])).lower()
                if plan_id not in PLAN_MAP:
                    plan_id = cur_d["plan_id"]
                cycle = str(body.get("billing_cycle", cur_d["billing_cycle"])).lower()
                if cycle not in ("monthly", "quarterly", "annual"):
                    cycle = cur_d["billing_cycle"]
                try:
                    shuttles = parse_int(body.get("active_shuttles"), cur_d["active_shuttles"], lo=1, field="active_shuttles")
                    whs = parse_int(body.get("warehouse_count"), cur_d["warehouse_count"], lo=1, field="warehouse_count")
                    mrr = parse_int(body.get("monthly_value_usd"), cur_d["monthly_value_usd"], lo=0, field="monthly_value_usd")
                except ValueError as e:
                    conn.close()
                    self.send_json(400, {"error": str(e)})
                    return
                notes = str(body.get("notes", cur_d["notes"] or ""))[:200]
                conn.execute(
                    "UPDATE partners SET status=?, plan_id=?, billing_cycle=?, active_shuttles=?, warehouse_count=?, monthly_value_usd=?, notes=? WHERE id=?",
                    (status, plan_id, cycle, shuttles, whs, mrr, notes, rec_id)
                )
                row = dict(conn.execute("SELECT * FROM partners WHERE id=?", (rec_id,)).fetchone())
                conn.commit()
                conn.close()
            broadcast_event("partner_updated", {"id": rec_id})
            self.send_json(200, {"partner": row})
            return

        # Admin: Update User Status
        if path.startswith("/api/admin/users/"):
            u = self.require_user(admin_only=True)
            if not u:
                return
            target_id = path.split("/")[-1]
            with _db_lock:
                conn = get_conn()
                existing = conn.execute("SELECT * FROM users WHERE id=?", (target_id,)).fetchone()
                if not existing:
                    conn.close()
                    self.send_json(404, {"error": "User not found."})
                    return
                if existing["id"] == u["id"] and body.get("status") == "suspended":
                    conn.close()
                    self.send_json(400, {"error": "Admin cannot suspend their own account."})
                    return
                status = str(body.get("status", existing["status"])).lower()
                if status not in ("active", "suspended"):
                    status = existing["status"]
                conn.execute("UPDATE users SET status=? WHERE id=?", (status, target_id))
                row = conn.execute("SELECT * FROM users WHERE id=?", (target_id,)).fetchone()
                conn.commit()
                conn.close()
            broadcast_event("user_updated", {"id": target_id})
            self.send_json(200, {"user": serialize_user(row)})
            return

        self.send_json(404, {"error": f"Unknown endpoint: {path}"})

    def do_DELETE(self):
        if not self.is_authorized(is_write=True):
            self.send_json(401, {"error": "Unauthorized"})
            return
        parsed = urlparse(self.path)
        if parsed.path.startswith("/api/blueprints/"):
            bid = parsed.path.split("/")[-1]
            with _db_lock:
                conn = get_conn()
                cur = conn.execute("DELETE FROM blueprints WHERE id=?", (bid,))
                conn.commit()
                deleted = cur.rowcount
                conn.close()
            self.send_json(200 if deleted else 404, {"deleted": bool(deleted), "id": bid})
            if deleted:
                broadcast_event("blueprint_deleted", {"id": bid})
            return
        if parsed.path.startswith("/api/admin/partners/"):
            u = self.require_user(admin_only=True)
            if not u:
                return
            pid = parsed.path.split("/")[-1]
            with _db_lock:
                conn = get_conn()
                cur = conn.execute("DELETE FROM partners WHERE id=?", (pid,))
                conn.commit()
                deleted = cur.rowcount
                conn.close()
            if deleted:
                broadcast_event("partner_updated", {"id": pid})
            self.send_json(200 if deleted else 404, {"deleted": bool(deleted), "id": pid})
            return
        self.send_json(404, {"error": "Not found"})

def main():
    init_db()
    server = ThreadingHTTPServer((HOST, PORT), RoboFlowHandler)
    print(f"==========================================================")
    print(f"  ROBOFLOW-AI Cloud Coordinator Backend")
    print(f"  URL:      http://localhost:{PORT}/")
    print(f"  Health:   http://localhost:{PORT}/api/health")
    print(f"  SSE Feed: http://localhost:{PORT}/api/stream")
    print(f"  Database: {DB_FILE}")
    print(f"  Auth Key: {'ENABLED (ROBOFLOW_API_KEY)' if API_KEY else 'OPEN (local dev)'}")
    print(f"  Portals:  User (?portal=user)  |  Admin (?portal=admin)")
    print(f"==========================================================")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down ROBOFLOW-AI server...")
        server.shutdown()

if __name__ == "__main__":
    main()
