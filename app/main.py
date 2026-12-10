"""ResolveIQ FastAPI application.

Run via:
    venv/bin/uvicorn app.main:app --reload --port 8000

Auto-generated OpenAPI docs:
    http://localhost:8000/docs     (Swagger UI)

app/main.py uses:
- app/routers/health.py     → GET /health
- app/routers/tickets.py    → /tickets endpoints
- app/routers/overview.py   → /overview endpoints
- db/session.py             → engine.dispose() on shutdown
- db/redis_client.py        → redis_client.close() on shutdown
"""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.routers import health, overview, tickets, intake, csv_intake
from app.csv_access_log import install_csv_access_filter
from db.redis_client import redis_client
from db.session import engine
from services.triage_service import PRIMARY_MODEL, FALLBACK_MODEL


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    csv_intake.get_csv_limits()  # Fail closed at startup on invalid CSV settings.
    install_csv_access_filter()
    logger.info("Starting ResolveIQ API")
    yield
    # Close pools so the process exits cleanly
    logger.info("Shutting down — closing connection pools")
    await engine.dispose()
    await redis_client.close()


app = FastAPI(
    title="ResolveIQ API",
    description=(
        "AI-Powered Customer Support Intelligence & Request Management. "
        "Classifies support requests by priority, category, and sentiment "
        f"via Groq: primary {PRIMARY_MODEL}, fallback {FALLBACK_MODEL}. "
        "Includes retry-and-fallback resilience, Redis classification caching, "
        "durable PostgreSQL analysis, and SQL-validated overview caching."
    ),
    version="1.0.0",
    openapi_tags=[
        {
            "name": "System Health",
            "description": "Check whether the ResolveIQ API is responding.",
        },
        {
            "name": "Support Requests",
            "description": "Create, browse, and analyze customer support requests.",
        },
        {
            "name": "Support Analytics",
            "description": "Read and refresh the Support Intelligence Overview.",
        },
        {
            "name": "API Intake",
            "description": "Authenticated local-development integration intake and scoped status/result retrieval.",
        },
    ],
    lifespan=lifespan,
    redoc_url=None,    # Disable /redoc — /docs (Swagger UI) covers the same purpose
)

# CORS — permissive for the local demo. Lock down in production.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(health.router)
app.include_router(tickets.router)
app.include_router(overview.router)
app.include_router(intake.router)
app.include_router(csv_intake.router)
