import os
import sys

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

# Ensure serverless SQLite path is writable even if VERCEL env var is absent
if not os.environ.get("ROBOFLOW_DB_PATH") and os.environ.get("VERCEL"):
    os.environ["ROBOFLOW_DB_PATH"] = os.path.join("/tmp", "roboflow_cloud.db")

import roboflow_server as srv

srv.init_db()


class handler(srv.RoboFlowHandler):
    """Vercel Python Serverless Function entrypoint for /api/* routes."""

    def __init__(self, request, client_address, server):
        if not os.path.exists(srv.DB_FILE):
            srv.init_db()
        super().__init__(request, client_address, server)
