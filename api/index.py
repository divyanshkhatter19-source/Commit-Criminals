"""Vercel entrypoint: serves the single-file FastAPI backend as a function.

vercel.json rewrites /api/*, /health, /ready, /docs, /openapi.json, /metrics
and /webhooks/* here; the static frontend (index.html) is served directly.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from triage_backend_ONE_FILE import app  # noqa: E402,F401
